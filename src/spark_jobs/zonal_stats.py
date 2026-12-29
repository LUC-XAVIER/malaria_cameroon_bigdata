"""Distributed Spark job for country/year raster zonal statistics (T13).

Distributes GeoTIFF rasters across Spark workers, computes zonal statistics per
ISO3 country and calendar year (with optional ``month`` for monthly series and
optional per-task ``iso3`` scoping for country-specific rasters), writes
crash-safe per-file checkpoints for partial resume, and consolidates the run
output into Parquet.
"""
from __future__ import annotations

import argparse
import os
import sys
from collections import Counter
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.run_context import create_run_id
from spark_jobs.zonal_stats_core import (
    DEFAULT_YEAR_REGEX,
    CheckpointStore,
    RasterTask,
    build_s3_config_from_env,
    compute_task_checkpoint_signature,
    discover_raster_tasks,
    ensure_s3_bucket,
    load_boundaries,
    load_iso3_allowlist,
    load_tasks_from_manifest,
    make_s3_client,
    parse_s3_uri,
    process_raster_task,
    to_spark_s3a_uri,
)

ZONAL_SPARK_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("iso3", StringType(), False),
        StructField("year", IntegerType(), False),
        StructField("month", IntegerType(), True),
        StructField("source_id", StringType(), False),
        StructField("metric", StringType(), False),
        StructField("unit", StringType(), False),
        StructField("pixel_count", LongType(), False),
        StructField("stat_sum", DoubleType(), True),
        StructField("stat_mean", DoubleType(), True),
        StructField("stat_min", DoubleType(), True),
        StructField("stat_max", DoubleType(), True),
        StructField("nodata_used", DoubleType(), True),
        StructField("source_file", StringType(), False),
        StructField("file_id", StringType(), False),
        StructField("computed_at", TimestampType(), False),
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


def run_zonal_stats_job(
    spark: SparkSession,
    *,
    tasks: list[RasterTask],
    boundaries: list[dict[str, Any]],
    output_uri: str,
    run_id: str,
    checkpoint_dir: str | None = None,
    force: bool = False,
    partitions: int | None = None,
    s3_config: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Execute distributed zonal stats with per-file checkpoint/resume and Parquet output."""
    if not tasks:
        raise ValueError("No raster tasks provided")

    id_counts = Counter(t.file_id for t in tasks)
    duplicates = sorted(fid for fid, cnt in id_counts.items() if cnt > 1)
    if duplicates:
        raise ValueError(
            f"Duplicate file_id(s) detected in raster tasks: {duplicates}"
        )

    output_clean = to_spark_s3a_uri(output_uri.rstrip("/"))
    resolved_checkpoint_dir = to_spark_s3a_uri(
        (checkpoint_dir or f"{output_clean}/_checkpoints").rstrip("/")
    )
    store = CheckpointStore(resolved_checkpoint_dir, s3_config=s3_config)

    output_s3 = parse_s3_uri(output_clean)
    if output_s3 is not None:
        ensure_s3_bucket(make_s3_client(s3_config), output_s3[0])

    boundary_iso3s = [b["iso3"] for b in boundaries]
    done_candidates = set() if force else store.list_done_file_ids()
    skipped_tasks: list[RasterTask] = []
    pending_tasks: list[RasterTask] = []
    for task in tasks:
        if not force and task.file_id in done_candidates:
            expected_sig = compute_task_checkpoint_signature(task, boundary_iso3s)
            if store.is_done_with_signature(task.file_id, expected_sig):
                skipped_tasks.append(task)
                continue
        pending_tasks.append(task)

    worker_results: list[dict[str, Any]] = []
    if pending_tasks:
        boundaries_bc = spark.sparkContext.broadcast(boundaries)
        effective_s3_config = s3_config if s3_config is not None else build_s3_config_from_env()
        num_slices = (
            min(len(pending_tasks), partitions)
            if partitions and partitions > 0
            else len(pending_tasks)
        )

        def _process_partition(task_dicts):
            b_val = boundaries_bc.value
            for item in task_dicts:
                task = RasterTask.from_dict(item)
                yield process_raster_task(
                    task,
                    b_val,
                    run_id=run_id,
                    checkpoint_dir=resolved_checkpoint_dir,
                    s3_config=effective_s3_config,
                )

        try:
            rdd = spark.sparkContext.parallelize(
                [t.to_dict() for t in pending_tasks], numSlices=num_slices
            )
            worker_results = rdd.mapPartitions(_process_partition).collect()
        finally:
            boundaries_bc.unpersist(blocking=False)

    failed = [r for r in worker_results if r["status"] != "processed"]
    if failed:
        details = "; ".join(f"{r['file_id']} ({r['error']})" for r in failed)
        raise RuntimeError(
            f"{len(failed)}/{len(pending_tasks)} raster file(s) failed; "
            f"re-run with the same --checkpoint-dir to resume: {details}"
        )

    parquet_paths = [store.data_parquet_uri(t.file_id) for t in tasks]
    consolidated_df = (
        spark.read.schema(ZONAL_SPARK_SCHEMA)
        .parquet(*parquet_paths)
        .withColumn("run_id", F.lit(run_id))
        .withColumn("iso3", F.upper(F.trim(F.col("iso3"))))
        .orderBy("source_id", "year", "month", "iso3", "file_id")
    )

    final_parquet_uri = f"{output_clean}/data"
    consolidated_df.write.mode("overwrite").parquet(final_parquet_uri)
    total_rows = spark.read.parquet(final_parquet_uri).count()

    workers_used = sorted({r["worker_host"] for r in worker_results if r.get("worker_host")})
    return {
        "run_id": run_id,
        "total_files": len(tasks),
        "skipped_files": len(skipped_tasks),
        "processed_files": len(worker_results),
        "failed_files": 0,
        "total_rows": total_rows,
        "workers_used": workers_used,
        "checkpoint_dir": resolved_checkpoint_dir,
        "output_parquet": final_parquet_uri,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Distributed Spark zonal statistics per country (ISO3) and year (T13)."
    )
    parser.add_argument("--run-id", default=None, help="Execution run_id (default: generated UTC run_id)")
    parser.add_argument("--boundaries", required=True, help="GeoJSON boundaries path or s3a:// URI")
    parser.add_argument("--iso3-field", default=None, help="GeoJSON property name for ISO3 (default: auto-detect)")
    parser.add_argument(
        "--iso3-filter",
        default=None,
        help="Comma-separated ISO3 codes (e.g. CMR,NGA) or path to CSV with 'iso3' column",
    )
    parser.add_argument(
        "--include-non-sovereign",
        action="store_true",
        help="Include rows with is_sovereign_state=false when --iso3-filter points to a CSV",
    )
    parser.add_argument("--manifest", default=None, help="JSON manifest describing rasters to process")
    parser.add_argument(
        "--input",
        action="append",
        default=[],
        help="Raster file, directory, glob, or s3a:// prefix (repeatable when --manifest is omitted)",
    )
    parser.add_argument("--source-id", default=None, help="Source identifier (required with --input)")
    parser.add_argument("--metric", default=None, help="Metric name, e.g. population, rain_mm_mean (required with --input)")
    parser.add_argument("--unit", default=None, help="Measurement unit, e.g. persons, mm, degC (required with --input)")
    parser.add_argument("--year-regex", default=DEFAULT_YEAR_REGEX, help="Regex to extract 4-digit year from filename")
    parser.add_argument("--month", type=int, default=None, help="Optional calendar month (1-12) for monthly rasters")
    parser.add_argument("--iso3", default=None, help="Optional ISO3 scope for country-specific rasters (e.g. WorldPop)")
    parser.add_argument("--nodata", type=float, default=None, help="Explicit nodata override (e.g. -9999.0 for CHIRPS)")
    parser.add_argument("--min-valid", type=float, default=None, help="Optional lower bound for valid pixel values")
    parser.add_argument("--max-valid", type=float, default=None, help="Optional upper bound for valid pixel values")
    parser.add_argument("--all-touched", action="store_true", help="Include all pixels touched by polygon geometries")
    parser.add_argument("--output", required=True, help="Output base path or s3a://bucket/prefix")
    parser.add_argument(
        "--checkpoint-dir",
        default=None,
        help="Per-file checkpoint directory/URI (default: <output>/_checkpoints)",
    )
    parser.add_argument("--force", action="store_true", help="Recompute all rasters even if checkpoints exist")
    parser.add_argument("--partitions", type=int, default=None, help="Max Spark partitions for raster distribution")
    parser.add_argument("--master", default=None, help="Spark master URL (default: SPARK_MASTER_URL or local[*])")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_id = args.run_id or create_run_id()
    s3_config = build_s3_config_from_env()

    if args.manifest:
        tasks = load_tasks_from_manifest(args.manifest, s3_config=s3_config)
    else:
        if not args.input or not args.source_id or not args.metric or not args.unit:
            raise SystemExit(
                "Either --manifest OR (--input, --source-id, --metric, --unit) must be provided."
            )
        tasks = discover_raster_tasks(
            args.input,
            source_id=args.source_id,
            metric=args.metric,
            unit=args.unit,
            year_regex=args.year_regex,
            month=args.month,
            iso3=args.iso3,
            nodata=args.nodata,
            min_valid=args.min_valid,
            max_valid=args.max_valid,
            all_touched=args.all_touched,
            s3_config=s3_config,
        )

    iso3_allowlist = load_iso3_allowlist(
        args.iso3_filter, include_non_sovereign=args.include_non_sovereign
    )
    boundaries = load_boundaries(
        args.boundaries,
        iso3_field=args.iso3_field,
        iso3_allowlist=iso3_allowlist,
        s3_config=s3_config,
    )

    spark = build_spark_session("t13-zonal-stats", master=args.master)
    try:
        summary = run_zonal_stats_job(
            spark,
            tasks=tasks,
            boundaries=boundaries,
            output_uri=args.output,
            run_id=run_id,
            checkpoint_dir=args.checkpoint_dir,
            force=args.force,
            partitions=args.partitions,
            s3_config=s3_config,
        )
    finally:
        spark.stop()

    print(
        f"[OK] zonal_stats complete: run_id={summary['run_id']} | "
        f"files={summary['total_files']} (processed={summary['processed_files']}, "
        f"skipped={summary['skipped_files']}) | rows={summary['total_rows']} | "
        f"workers={summary['workers_used']} | output={summary['output_parquet']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
