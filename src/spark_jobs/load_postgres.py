"""Idempotent Spark JDBC loader for Silver Parquet into PostgreSQL (T14).

Loads a ``run_id``-scoped Silver Parquet dataset into PostgreSQL via Spark JDBC
using an atomic staging-table swap inside a single PostgreSQL transaction:

1. Spark writes rows via JDBC to a unique staging table (``LIKE <target> INCLUDING DEFAULTS``).
2. PostgreSQL atomically deletes existing rows for ``run_id`` and inserts from
   staging into ``<target>`` (enforcing all PK, FK, and CHECK constraints).
3. The staging table is always dropped in a ``finally`` block.

Replaying the same ``run_id`` never duplicates rows and never modifies other runs.
``ops.runs.status`` is never automatically promoted to ``'success'`` so partial or
test runs cannot shadow ``*_current`` views.
"""
from __future__ import annotations

import argparse
import os
import sys
from contextlib import closing
from pathlib import Path
from typing import Any

import psycopg2
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.clean_join import build_spark_session, validate_silver_panel_df
from spark_jobs.s3_utils import (
    build_s3_config_from_env,
    make_s3_client,
    parse_s3_uri,
    to_spark_s3a_uri,
)
from spark_jobs.silver_contract import ALLOWED_TARGET_TABLES, make_staging_table_name


def build_pg_config_from_env() -> dict[str, Any]:
    """Read PostgreSQL platform connection parameters from environment variables."""
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.environ["PLATFORM_DB"],
        "user": os.environ["PLATFORM_DB_USER"],
        "password": os.environ["PLATFORM_DB_PASSWORD"],
    }


def ensure_ops_run_row(
    pg_config: dict[str, Any],
    *,
    run_id: str,
    dag_run_id: str | None = None,
    git_commit: str | None = None,
    sources: list[str] | None = None,
) -> None:
    """Ensure ``ops.runs`` has a row for ``run_id`` (status='running') without promoting it."""
    with closing(psycopg2.connect(**pg_config)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.runs (run_id, dag_run_id, git_commit, status, sources)
                VALUES (%s, %s, %s, 'running', %s)
                ON CONFLICT (run_id) DO NOTHING
                """,
                (run_id, dag_run_id, git_commit, sources or []),
            )


def verify_ops_run_exists(pg_config: dict[str, Any], *, run_id: str) -> None:
    """Fail fast before JDBC staging if ``ops.runs`` does not contain ``run_id``."""
    with closing(psycopg2.connect(**pg_config)) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM ops.runs WHERE run_id = %s", (run_id,))
            if cur.fetchone() is None:
                raise ValueError(
                    f"run_id {run_id!r} not found in ops.runs; register the run first or pass --ensure-run-row"
                )


def _resolve_input_uri(input_uri: str, run_id: str | None) -> str:
    """Support passing either ``<silver_base>/<run_id>`` directly or ``<silver_base>`` + ``--run-id``."""
    clean = to_spark_s3a_uri(input_uri.rstrip("/"))
    if run_id and not clean.endswith(f"/{run_id}"):
        s3_parts = parse_s3_uri(clean)
        if s3_parts is None:
            candidate = Path(clean) / run_id
            if candidate.exists():
                return str(candidate)
        else:
            bucket, prefix = s3_parts
            candidate_prefix = f"{prefix.rstrip('/')}/{run_id}" if prefix else run_id
            s3_config = build_s3_config_from_env()
            if s3_config.get("endpoint_url") and s3_config.get("aws_access_key_id"):
                client = make_s3_client(s3_config)
                resp = client.list_objects_v2(Bucket=bucket, Prefix=f"{candidate_prefix}/", MaxKeys=1)
                if resp.get("Contents"):
                    return f"s3a://{bucket}/{candidate_prefix}"
    return clean


def _resolve_single_run_id(df: DataFrame, expected_run_id: str | None) -> str:
    if "run_id" not in df.columns:
        raise ValueError("Input Parquet dataset is missing required 'run_id' column")

    distinct_rows = df.select("run_id").distinct().limit(2).collect()
    if not distinct_rows:
        if expected_run_id:
            return expected_run_id
        raise ValueError("Input Parquet dataset is empty and --run-id was not provided")

    if len(distinct_rows) > 1:
        found = [r["run_id"] for r in distinct_rows]
        raise ValueError(
            f"Input Parquet contains multiple run_id values ({found}); "
            "load_postgres expects a single run_id per invocation"
        )

    actual_run_id = distinct_rows[0]["run_id"]
    if not actual_run_id or not isinstance(actual_run_id, str):
        raise ValueError(f"Invalid run_id in input Parquet: {actual_run_id!r}")
    if expected_run_id is not None and actual_run_id != expected_run_id:
        raise ValueError(
            f"Input Parquet run_id {actual_run_id!r} does not match --run-id {expected_run_id!r}"
        )
    return actual_run_id


def load_parquet_to_postgres(
    spark: SparkSession,
    *,
    input_uri: str,
    pg_config: dict[str, Any],
    table: str = "silver.panel_country_year",
    run_id: str | None = None,
    ensure_run_row: bool = False,
    dag_run_id: str | None = None,
    git_commit: str | None = None,
    sources: list[str] | None = None,
    batch_size: int = 1000,
) -> dict[str, Any]:
    """Load a Silver Parquet run into PostgreSQL idempotently via Spark JDBC + staging swap."""
    if table not in ALLOWED_TARGET_TABLES:
        raise ValueError(
            f"Unsupported target table {table!r}; allowed: {sorted(ALLOWED_TARGET_TABLES)}"
        )
    target_columns = ALLOWED_TARGET_TABLES[table]
    resolved_uri = _resolve_input_uri(input_uri, run_id)

    df = spark.read.parquet(resolved_uri).cache()
    try:
        resolved_run_id = _resolve_single_run_id(df, run_id)
        missing_cols = [c for c in target_columns if c not in df.columns]
        if missing_cols:
            raise ValueError(
                f"Input Parquet at {resolved_uri} is missing column(s) for {table}: {missing_cols}"
            )

        ordered_df = df.select(*target_columns)
        warnings: list[str] = []
        if table == "silver.panel_country_year":
            warnings = validate_silver_panel_df(ordered_df, expected_run_id=resolved_run_id)

        input_rows = ordered_df.count()

        if ensure_run_row:
            ensure_ops_run_row(
                pg_config,
                run_id=resolved_run_id,
                dag_run_id=dag_run_id,
                git_commit=git_commit,
                sources=sources,
            )
        else:
            verify_ops_run_exists(pg_config, run_id=resolved_run_id)

        staging_table = make_staging_table_name(table)
        jdbc_url = f"jdbc:postgresql://{pg_config['host']}:{pg_config['port']}/{pg_config['dbname']}"
        cols_sql = ", ".join(target_columns)

        with closing(psycopg2.connect(**pg_config)) as conn:
            with conn, conn.cursor() as cur:
                cur.execute(f"CREATE TABLE {staging_table} (LIKE {table} INCLUDING DEFAULTS)")

        try:
            if input_rows > 0:
                (
                    ordered_df.write.format("jdbc")
                    .option("url", jdbc_url)
                    .option("dbtable", staging_table)
                    .option("user", pg_config["user"])
                    .option("password", pg_config["password"])
                    .option("driver", "org.postgresql.Driver")
                    .option("batchsize", str(batch_size))
                    .mode("append")
                    .save()
                )

            with closing(psycopg2.connect(**pg_config)) as conn:
                with conn, conn.cursor() as cur:
                    cur.execute(f"DELETE FROM {table} WHERE run_id = %s", (resolved_run_id,))
                    rows_deleted = cur.rowcount
                    if input_rows > 0:
                        cur.execute(
                            f"INSERT INTO {table} ({cols_sql}) SELECT {cols_sql} FROM {staging_table}"
                        )
                        rows_inserted = cur.rowcount
                    else:
                        rows_inserted = 0
                    cur.execute(
                        f"SELECT COUNT(*) FROM {table} WHERE run_id = %s",
                        (resolved_run_id,),
                    )
                    rows_in_target = int(cur.fetchone()[0])
        finally:
            try:
                with closing(psycopg2.connect(**pg_config)) as conn:
                    with conn, conn.cursor() as cur:
                        cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
            except Exception as cleanup_err:
                print(
                    f"[WARN] Failed to drop staging table {staging_table}: {cleanup_err}",
                    file=sys.stderr,
                )
    finally:
        df.unpersist(blocking=False)

    return {
        "run_id": resolved_run_id,
        "table": table,
        "input_uri": resolved_uri,
        "input_rows": input_rows,
        "rows_deleted": rows_deleted,
        "rows_inserted": rows_inserted,
        "rows_in_target_for_run": rows_in_target,
        "warnings": warnings,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Idempotently load Silver Parquet into PostgreSQL via Spark JDBC (T14)."
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Path or s3a:// URI to Silver Parquet (<output>/<run_id> or <output> with --run-id)",
    )
    parser.add_argument("--run-id", default=None, help="Expected run_id (validated against Parquet)")
    parser.add_argument(
        "--table",
        default="silver.panel_country_year",
        choices=sorted(ALLOWED_TARGET_TABLES),
        help="Target PostgreSQL table (default: silver.panel_country_year)",
    )
    parser.add_argument(
        "--ensure-run-row",
        action="store_true",
        help="Insert a 'running' row into ops.runs if missing (never promotes to 'success')",
    )
    parser.add_argument("--dag-run-id", default=None, help="Optional dag_run_id when using --ensure-run-row")
    parser.add_argument("--git-commit", default=None, help="Optional git_commit when using --ensure-run-row")
    parser.add_argument(
        "--sources",
        default=None,
        help="Optional comma-separated source_ids when using --ensure-run-row",
    )
    parser.add_argument("--batch-size", type=int, default=1000, help="JDBC batchsize (default: 1000)")
    parser.add_argument("--master", default=None, help="Spark master URL (default: SPARK_MASTER_URL or local[*])")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    pg_config = build_pg_config_from_env()
    sources = [s.strip() for s in args.sources.split(",") if s.strip()] if args.sources else None

    spark = build_spark_session("t14-load-postgres", master=args.master)
    try:
        summary = load_parquet_to_postgres(
            spark,
            input_uri=args.input,
            pg_config=pg_config,
            table=args.table,
            run_id=args.run_id,
            ensure_run_row=args.ensure_run_row,
            dag_run_id=args.dag_run_id,
            git_commit=args.git_commit or os.getenv("GIT_COMMIT") or None,
            sources=sources,
            batch_size=args.batch_size,
        )
    finally:
        spark.stop()

    for warning in summary["warnings"]:
        print(f"[WARN] {warning}", file=sys.stderr)

    print(
        f"[OK] load_postgres complete: table={summary['table']} | run_id={summary['run_id']} | "
        f"deleted={summary['rows_deleted']} | inserted={summary['rows_inserted']} | "
        f"total_for_run={summary['rows_in_target_for_run']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
