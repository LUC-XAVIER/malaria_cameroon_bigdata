"""Distributed Spark job for Bronze-to-Silver cleaning and joining (T14).

Applies declarative source mappings (``mappings/silver_panel_mapping.json`` by
default), joins Bronze sources on ``(iso3, year)``, enriches country metadata
from ``mappings/country_iso3.csv``, enforces the ``silver.panel_country_year``
data contract, and writes Parquet scoped by ``run_id`` (``<output>/<run_id>``).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    DoubleType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from common.run_context import create_run_id
from spark_jobs.silver_contract import (
    DECIMAL_SPECS,
    INTEGER_METRIC_COLUMNS,
    NON_NEGATIVE_COLUMNS,
    PANEL_COLUMNS,
    PANEL_METRIC_COLUMNS,
    PERCENTAGE_COLUMNS,
    YEAR_MAX,
    YEAR_MIN,
    PanelMappingConfig,
    SourceMapping,
    load_country_reference,
    load_panel_mapping,
    normalize_iso3,
)
from spark_jobs.s3_utils import (
    build_s3_config_from_env,
    ensure_s3_bucket,
    make_s3_client,
    parse_s3_uri,
    to_spark_s3a_uri,
)

SILVER_PANEL_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("iso3", StringType(), False),
        StructField("country_name", StringType(), False),
        StructField("who_region", StringType(), True),
        StructField("year", ShortType(), False),
        StructField("cases_estimated", DecimalType(18, 4), True),
        StructField("cases_reported", LongType(), True),
        StructField("incidence_per_1000_at_risk", DecimalType(12, 4), True),
        StructField("population", LongType(), True),
        StructField("rain_mm_mean", DecimalType(12, 4), True),
        StructField("temp_c_mean", DecimalType(8, 4), True),
        StructField("gdp_per_capita", DecimalType(18, 4), True),
        StructField("rural_share_pct", DecimalType(7, 4), True),
        StructField("health_spend_pct_gdp", DecimalType(7, 4), True),
        StructField("itn_coverage_pct", DecimalType(7, 4), True),
    ]
)

COUNTRY_REF_SCHEMA = StructType(
    [
        StructField("iso3", StringType(), False),
        StructField("country_name", StringType(), False),
        StructField("who_region", StringType(), True),
    ]
)


def build_spark_session(app_name: str, master: str | None = None) -> SparkSession:
    """Create a SparkSession configured for local MinIO S3A when credentials exist."""
    resolved_master = master or os.getenv("SPARK_MASTER_URL") or "local[*]"
    builder = SparkSession.builder.appName(app_name).master(resolved_master)

    minio_endpoint = os.getenv("MINIO_ENDPOINT")
    minio_user = os.getenv("MINIO_ROOT_USER")
    minio_password = os.getenv("MINIO_ROOT_PASSWORD")
    if minio_endpoint and minio_user and minio_password:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", minio_user)
            .config("spark.hadoop.fs.s3a.secret.key", minio_password)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
    return builder.getOrCreate()


def _metric_spark_type(column: str):
    if column in INTEGER_METRIC_COLUMNS:
        return LongType()
    if column in DECIMAL_SPECS:
        precision, scale = DECIMAL_SPECS[column]
        return DecimalType(precision, scale)
    return DoubleType()


def _empty_source_df(spark: SparkSession, target_column: str) -> DataFrame:
    schema = StructType(
        [
            StructField("iso3", StringType(), False),
            StructField("year", ShortType(), False),
            StructField(target_column, DoubleType(), True),
        ]
    )
    return spark.createDataFrame([], schema=schema)


def _s3_directory_prefix(prefix: str) -> str:
    """Ensure a non-empty S3 directory prefix ends with ``/`` to prevent cross-run collisions."""
    clean = prefix.rstrip("/")
    return f"{clean}/" if clean else ""


def _list_json_data_files(
    source_uri: str,
    *,
    s3_config: dict[str, str] | None = None,
) -> list[str]:
    """List JSON data files under a path/prefix while skipping ``manifest.json``."""
    s3_parts = parse_s3_uri(source_uri)
    if s3_parts is not None:
        bucket, prefix = s3_parts
        if prefix.lower().endswith(".json"):
            name = prefix.rsplit("/", 1)[-1]
            return [] if name == "manifest.json" else [f"s3a://{bucket}/{prefix}"]
        dir_prefix = _s3_directory_prefix(prefix)
        client = make_s3_client(s3_config)
        paginator = client.get_paginator("list_objects_v2")
        files: list[str] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=dir_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                name = key.rsplit("/", 1)[-1]
                if name.lower().endswith(".json") and name != "manifest.json":
                    files.append(f"s3a://{bucket}/{key}")
        return sorted(files)

    path = Path(source_uri)
    if path.is_file():
        return [] if path.name == "manifest.json" else [str(path)]
    if path.is_dir():
        return sorted(
            str(p)
            for p in path.iterdir()
            if p.is_file() and p.suffix.lower() == ".json" and p.name != "manifest.json"
        )
    return []


def _source_exists(source_uri: str, *, s3_config: dict[str, str] | None = None) -> bool:
    s3_parts = parse_s3_uri(source_uri)
    if s3_parts is not None:
        bucket, prefix = s3_parts
        client = make_s3_client(s3_config)
        is_file_like = prefix.lower().endswith((".json", ".csv", ".parquet"))
        query_prefix = prefix if is_file_like else _s3_directory_prefix(prefix)
        resp = client.list_objects_v2(Bucket=bucket, Prefix=query_prefix, MaxKeys=1)
        return bool(resp.get("Contents"))
    return Path(source_uri).exists()


def _apply_spark_filters(df: DataFrame, filters: dict[str, Any], *, source_id: str) -> DataFrame:
    """Apply mapping equality and null filters to a Spark DataFrame."""
    result = df
    cols = set(result.columns)
    for key, expected in filters.items():
        if expected is None:
            if key in cols:
                result = result.filter(
                    F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == "")
                )
        else:
            if key not in cols:
                raise ValueError(
                    f"Source {source_id!r}: filter column {key!r} not found in columns {sorted(cols)}"
                )
            result = result.filter(
                F.col(key).isNotNull() & (F.trim(F.col(key).cast("string")) == str(expected).strip())
            )
    return result


def read_mapped_source(
    spark: SparkSession,
    mapping: SourceMapping,
    source_uri: str,
    *,
    s3_config: dict[str, str] | None = None,
) -> DataFrame:
    """Read a single Bronze source and normalize it to ``(iso3, year, <target_column>)``."""
    spark_uri = to_spark_s3a_uri(source_uri)
    if mapping.format in ("who_gho_json", "json"):
        data_files = _list_json_data_files(spark_uri, s3_config=s3_config)
        if not data_files:
            return _empty_source_df(spark, mapping.target_column)
        raw_df = spark.read.option("multiLine", "true").json(data_files)
        items_key = mapping.items_key or ("value" if mapping.format == "who_gho_json" else None)
        if items_key:
            if items_key not in raw_df.columns:
                raise ValueError(
                    f"Source {mapping.source_id!r}: items_key {items_key!r} missing from JSON columns {raw_df.columns}"
                )
            field_type = raw_df.schema[items_key].dataType
            if isinstance(field_type, ArrayType) and isinstance(field_type.elementType, StructType):
                df = raw_df.select(F.explode(F.col(items_key)).alias("_item")).select("_item.*")
            else:
                # Empty JSON array across all pages -> no records
                return _empty_source_df(spark, mapping.target_column)
        else:
            df = raw_df
    elif mapping.format == "parquet":
        reader = spark.read
        if not spark_uri.lower().endswith(".parquet"):
            reader = reader.option("pathGlobFilter", "*.parquet")
        df = reader.parquet(spark_uri)
    elif mapping.format == "csv":
        reader = spark.read.option("header", "true").option("inferSchema", "false")
        if not spark_uri.lower().endswith(".csv"):
            reader = reader.option("pathGlobFilter", "*.csv")
        df = reader.csv(spark_uri)
    else:
        raise ValueError(f"Unsupported format {mapping.format!r} for source {mapping.source_id!r}")

    df = _apply_spark_filters(df, mapping.filters, source_id=mapping.source_id)

    for required_col in (mapping.iso3_field, mapping.year_field, mapping.value_field):
        if required_col not in df.columns:
            raise ValueError(
                f"Source {mapping.source_id!r}: required column {required_col!r} missing from {sorted(df.columns)}"
            )

    iso3_expr = F.upper(F.trim(F.col(mapping.iso3_field).cast("string")))
    year_double = F.col(mapping.year_field).cast("double")
    year_expr = F.when(
        year_double.isNotNull() & (year_double == F.floor(year_double)),
        year_double.cast(ShortType()),
    ).otherwise(F.lit(None).cast(ShortType()))

    raw_val_str = F.trim(F.col(mapping.value_field).cast("string"))
    is_missing_val = (
        F.col(mapping.value_field).isNull()
        | (raw_val_str == "")
        | F.lower(raw_val_str).isin("null", "none", "nan", "na")
    )
    cast_double = F.col(mapping.value_field).cast(DoubleType())
    is_infinite = (cast_double == F.lit(float("inf"))) | (cast_double == F.lit(float("-inf")))

    # Guard against Spark 3.5 non-ANSI silent NULL coercion on unparseable non-blank strings or ±Inf
    bad_val_df = df.filter(
        iso3_expr.isNotNull()
        & (iso3_expr != "")
        & year_expr.isNotNull()
        & (~is_missing_val)
        & (cast_double.isNull() | is_infinite)
    )
    bad_val_count = bad_val_df.count()
    if bad_val_count > 0:
        sample = bad_val_df.select(mapping.iso3_field, mapping.year_field, mapping.value_field).limit(5).collect()
        raise ValueError(
            f"Source {mapping.source_id!r} contains {bad_val_count} unparseable or infinite "
            f"{mapping.value_field!r} value(s): "
            f"{[(r[0], r[1], r[2]) for r in sample]}"
        )

    val_double = F.when(is_missing_val, F.lit(None).cast(DoubleType())).otherwise(cast_double)

    scaled_val = F.when(
        val_double.isNotNull() & (~F.isnan(val_double)),
        val_double * F.lit(float(mapping.scale)) + F.lit(float(mapping.offset)),
    ).otherwise(F.lit(None).cast(DoubleType()))

    normalized = df.select(
        iso3_expr.alias("iso3"),
        year_expr.alias("year"),
        scaled_val.alias(mapping.target_column),
    ).filter(F.col("iso3").isNotNull() & (F.col("iso3") != "") & F.col("year").isNotNull())

    dup_count = normalized.groupBy("iso3", "year").count().filter(F.col("count") > 1).count()
    if dup_count > 0:
        sample = (
            normalized.groupBy("iso3", "year")
            .count()
            .filter(F.col("count") > 1)
            .limit(5)
            .collect()
        )
        raise ValueError(
            f"Source {mapping.source_id!r} contains {dup_count} duplicate (iso3, year) key(s): "
            f"{[(r['iso3'], r['year'], r['count']) for r in sample]}"
        )

    return normalized


def validate_silver_panel_df(panel_df: DataFrame, *, expected_run_id: str) -> list[str]:
    """Enforce ``silver.panel_country_year`` contract on a Spark DataFrame.

    Returns non-blocking warnings (e.g., ``cases_reported > cases_estimated``).
    Raises ``ValueError`` on any contract violation.
    """
    errors: list[str] = []
    warnings: list[str] = []

    if tuple(panel_df.columns) != PANEL_COLUMNS:
        raise ValueError(
            f"Schema column mismatch: expected {list(PANEL_COLUMNS)}, got {panel_df.columns}"
        )

    bad_run_id = panel_df.filter(
        F.col("run_id").isNull() | (F.col("run_id") != F.lit(expected_run_id))
    ).count()
    if bad_run_id > 0:
        errors.append(f"{bad_run_id} row(s) have null or mismatched run_id != {expected_run_id!r}")

    bad_iso3 = panel_df.filter(
        F.col("iso3").isNull() | (~F.col("iso3").rlike("^[A-Z]{3}$"))
    ).count()
    if bad_iso3 > 0:
        errors.append(f"{bad_iso3} row(s) have invalid iso3 (must match ^[A-Z]{{3}}$)")

    bad_name = panel_df.filter(
        F.col("country_name").isNull() | (F.trim(F.col("country_name")) == "")
    ).count()
    if bad_name > 0:
        errors.append(f"{bad_name} row(s) have missing country_name")

    bad_year = panel_df.filter(
        F.col("year").isNull() | (F.col("year") < YEAR_MIN) | (F.col("year") > YEAR_MAX)
    ).count()
    if bad_year > 0:
        errors.append(f"{bad_year} row(s) have year outside [{YEAR_MIN}, {YEAR_MAX}]")

    dup_keys = panel_df.groupBy("run_id", "iso3", "year").count().filter(F.col("count") > 1).count()
    if dup_keys > 0:
        errors.append(f"{dup_keys} duplicate primary key(s) on (run_id, iso3, year)")

    for col in NON_NEGATIVE_COLUMNS:
        neg_cnt = panel_df.filter(F.col(col).isNotNull() & (F.col(col) < 0)).count()
        if neg_cnt > 0:
            errors.append(f"{neg_cnt} row(s) have negative {col}")

    for col in PERCENTAGE_COLUMNS:
        oob_cnt = panel_df.filter(
            F.col(col).isNotNull() & ((F.col(col) < 0) | (F.col(col) > 100))
        ).count()
        if oob_cnt > 0:
            errors.append(f"{oob_cnt} row(s) have {col} outside [0, 100]")

    if errors:
        raise ValueError("Silver panel contract validation failed: " + "; ".join(errors))

    # Non-blocking data-contract check: flag cases_reported > cases_estimated without rejecting
    gt_df = panel_df.filter(
        F.col("cases_reported").isNotNull()
        & F.col("cases_estimated").isNotNull()
        & (F.col("cases_reported").cast("double") > F.col("cases_estimated").cast("double"))
    )
    gt_count = gt_df.count()
    if gt_count > 0:
        sample = gt_df.select("iso3", "year", "cases_reported", "cases_estimated").limit(5).collect()
        sample_str = ", ".join(
            f"{r['iso3']}/{r['year']} (reported={r['cases_reported']}, estimated={r['cases_estimated']})"
            for r in sample
        )
        warnings.append(
            f"{gt_count} row(s) have cases_reported > cases_estimated (non-blocking): {sample_str}"
        )

    return warnings


def run_clean_join_job(
    spark: SparkSession,
    *,
    mapping_config: PanelMappingConfig,
    source_paths: dict[str, str],
    output_uri: str,
    run_id: str,
    country_ref_path: str | None = None,
    iso3_filter: set[str] | None = None,
    include_non_sovereign: bool | None = None,
    s3_config: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Execute Bronze-to-Silver mapping, join, validation, and Parquet write per ``run_id``."""
    if not source_paths:
        raise ValueError("No Bronze source inputs were found or provided for clean_join")

    resolved_ref_path = country_ref_path or mapping_config.country_ref_path
    resolved_include_non_sov = (
        (not mapping_config.sovereign_only)
        if include_non_sovereign is None
        else include_non_sovereign
    )
    countries = load_country_reference(
        resolved_ref_path, include_non_sovereign=resolved_include_non_sov
    )
    if iso3_filter:
        countries = {k: v for k, v in countries.items() if k in iso3_filter}
        if not countries:
            raise ValueError(f"iso3_filter {sorted(iso3_filter)} matched 0 countries in {resolved_ref_path}")

    mapping_by_id = {s.source_id: s for s in mapping_config.sources}
    unknown = sorted(set(source_paths) - set(mapping_by_id))
    if unknown:
        raise ValueError(f"Unknown source_id(s) not declared in mapping: {unknown}")

    joined_df: DataFrame | None = None
    loaded_sources: list[str] = []
    for src_mapping in mapping_config.sources:
        uri = source_paths.get(src_mapping.source_id)
        if uri is None:
            continue
        src_df = read_mapped_source(spark, src_mapping, uri, s3_config=s3_config)
        loaded_sources.append(src_mapping.source_id)
        if joined_df is None:
            joined_df = src_df
        else:
            joined_df = joined_df.join(src_df, on=["iso3", "year"], how="full_outer")

    if joined_df is None:
        raise ValueError("No mapped sources were loaded")

    ref_rows = [(c.iso3, c.country_name, c.who_region) for c in countries.values()]
    country_df = spark.createDataFrame(ref_rows, schema=COUNTRY_REF_SCHEMA)

    enriched = joined_df.join(F.broadcast(country_df), on="iso3", how="inner").cache()
    try:
        existing_cols = set(enriched.columns)
        # Pre-cast guard against Spark 3.5 non-ANSI DecimalType(p, s) overflow silently turning values to NULL
        overflow_errors: list[str] = []
        for col in PANEL_METRIC_COLUMNS:
            if col not in existing_cols:
                continue
            if col in PERCENTAGE_COLUMNS:
                oob = enriched.filter(
                    F.col(col).isNotNull() & ((F.col(col) < 0) | (F.col(col) > 100))
                ).count()
                if oob > 0:
                    overflow_errors.append(f"{oob} row(s) have {col} outside [0, 100]")
            elif col in NON_NEGATIVE_COLUMNS:
                neg = enriched.filter(F.col(col).isNotNull() & (F.col(col) < 0)).count()
                if neg > 0:
                    overflow_errors.append(f"{neg} row(s) have negative {col}")
            if col in DECIMAL_SPECS:
                precision, scale = DECIMAL_SPECS[col]
                max_abs = float(10 ** (precision - scale))
                ovf = enriched.filter(
                    F.col(col).isNotNull() & (F.abs(F.col(col)) >= F.lit(max_abs))
                ).count()
                if ovf > 0:
                    overflow_errors.append(
                        f"{ovf} row(s) have {col} overflowing Decimal({precision},{scale})"
                    )
        if overflow_errors:
            raise ValueError(
                "Silver panel pre-cast validation failed: " + "; ".join(overflow_errors)
            )

        select_exprs = [
            F.lit(run_id).cast(StringType()).alias("run_id"),
            F.col("iso3").cast(StringType()).alias("iso3"),
            F.col("country_name").cast(StringType()).alias("country_name"),
            F.col("who_region").cast(StringType()).alias("who_region"),
            F.col("year").cast(ShortType()).alias("year"),
        ]
        for col in PANEL_METRIC_COLUMNS:
            target_type = _metric_spark_type(col)
            if col in existing_cols:
                if col in INTEGER_METRIC_COLUMNS:
                    expr = F.round(F.col(col), 0).cast(target_type).alias(col)
                else:
                    expr = F.col(col).cast(target_type).alias(col)
            else:
                expr = F.lit(None).cast(target_type).alias(col)
            select_exprs.append(expr)

        panel_df = enriched.select(*select_exprs).orderBy("iso3", "year").cache()
    finally:
        enriched.unpersist(blocking=False)

    try:
        warnings = validate_silver_panel_df(panel_df, expected_run_id=run_id)
        row_count = panel_df.count()

        output_base = to_spark_s3a_uri(output_uri.rstrip("/"))
        run_output_uri = f"{output_base}/{run_id}"
        output_s3 = parse_s3_uri(run_output_uri)
        if output_s3 is not None:
            ensure_s3_bucket(make_s3_client(s3_config), output_s3[0])

        panel_df.write.mode("overwrite").parquet(run_output_uri)
    finally:
        panel_df.unpersist(blocking=False)

    return {
        "run_id": run_id,
        "sources_loaded": loaded_sources,
        "row_count": row_count,
        "warnings": warnings,
        "output_parquet": run_output_uri,
    }


def _parse_source_overrides(entries: list[str]) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for entry in entries:
        if "=" not in entry:
            raise ValueError(f"Invalid --source value {entry!r}; expected format <source_id>=<path_or_uri>")
        src_id, path = entry.split("=", 1)
        src_id = src_id.strip()
        path = path.strip()
        if not src_id or not path:
            raise ValueError(f"Invalid --source value {entry!r}; both source_id and path must be non-empty")
        parsed[src_id] = path
    return parsed


def _parse_iso3_filter(raw: str | None) -> set[str] | None:
    if not raw:
        return None
    codes: set[str] = set()
    for part in raw.split(","):
        code = normalize_iso3(part)
        if code is None:
            raise ValueError(f"Invalid ISO3 code in --iso3-filter: {part!r}")
        codes.add(code)
    return codes or None


def resolve_bronze_source_paths(
    mapping_config: PanelMappingConfig,
    *,
    bronze_root: str | None,
    run_id: str,
    explicit_sources: dict[str, str],
    s3_config: dict[str, str] | None = None,
) -> dict[str, str]:
    """Discover ``<bronze_root>/<source_id>/<run_id>`` paths and merge explicit overrides."""
    resolved: dict[str, str] = {}
    if bronze_root:
        base = to_spark_s3a_uri(bronze_root.rstrip("/"))
        for src in mapping_config.sources:
            if src.source_id in explicit_sources:
                continue
            candidate = f"{base}/{src.source_id}/{run_id}"
            if _source_exists(candidate, s3_config=s3_config):
                resolved[src.source_id] = candidate
    resolved.update(explicit_sources)
    return resolved


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Clean and join Bronze sources into Silver panel_country_year Parquet per run_id (T14)."
    )
    parser.add_argument("--run-id", default=None, help="Execution run_id (default: generated UTC run_id)")
    parser.add_argument(
        "--mapping",
        default="mappings/silver_panel_mapping.json",
        help="Path to declarative Silver panel mapping file (JSON or YAML)",
    )
    parser.add_argument(
        "--country-ref",
        default=None,
        help="Override path to country_iso3.csv reference table",
    )
    parser.add_argument(
        "--bronze-root",
        default=None,
        help="Bronze base directory or s3a://bucket/bronze prefix (discovers <root>/<source_id>/<run_id>)",
    )
    parser.add_argument(
        "--source",
        action="append",
        default=[],
        help="Explicit source input override as <source_id>=<path_or_s3a_uri> (repeatable)",
    )
    parser.add_argument(
        "--iso3-filter",
        default=None,
        help="Optional comma-separated ISO3 allowlist (e.g. CMR or CMR,NGA)",
    )
    parser.add_argument(
        "--include-non-sovereign",
        action="store_true",
        help="Include territories with is_sovereign_state=false from country_iso3.csv",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Silver output base directory or s3a://bucket/silver/panel_country_year (writes <output>/<run_id>)",
    )
    parser.add_argument("--master", default=None, help="Spark master URL (default: SPARK_MASTER_URL or local[*])")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_id = args.run_id or create_run_id()
    s3_config = build_s3_config_from_env()
    mapping_config = load_panel_mapping(args.mapping)
    explicit_sources = _parse_source_overrides(args.source)
    source_paths = resolve_bronze_source_paths(
        mapping_config,
        bronze_root=args.bronze_root,
        run_id=run_id,
        explicit_sources=explicit_sources,
        s3_config=s3_config,
    )
    iso3_filter = _parse_iso3_filter(args.iso3_filter)

    spark = build_spark_session("t14-silver-clean-join", master=args.master)
    try:
        summary = run_clean_join_job(
            spark,
            mapping_config=mapping_config,
            source_paths=source_paths,
            output_uri=args.output,
            run_id=run_id,
            country_ref_path=args.country_ref,
            iso3_filter=iso3_filter,
            include_non_sovereign=True if args.include_non_sovereign else None,
            s3_config=s3_config,
        )
    finally:
        spark.stop()

    for warning in summary["warnings"]:
        print(f"[WARN] {warning}", file=sys.stderr)

    print(
        f"[OK] clean_join complete: run_id={summary['run_id']} | "
        f"sources={summary['sources_loaded']} | rows={summary['row_count']} | "
        f"output={summary['output_parquet']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
