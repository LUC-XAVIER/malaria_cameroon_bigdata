"""T03 smoke test: verify Spark cluster, geospatial libs, MinIO S3A, and PostgreSQL JDBC."""
from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

import boto3
import psycopg2
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, "/opt/project/src")
from common.run_context import create_run_id


def ensure_bucket(s3_client, bucket: str) -> None:
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError:
        s3_client.create_bucket(Bucket=bucket)


def cleanup_s3_prefix(s3_client, bucket: str, prefix: str) -> None:
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    objects = [{"Key": obj["Key"]} for obj in resp.get("Contents", [])]
    if objects:
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": objects})


def check_worker_geolibs(_partition_iter):
    import geopandas
    import pyproj
    import rasterio
    import rasterstats
    import shapely

    yield (
        f"geopandas={geopandas.__version__}, "
        f"rasterio={rasterio.__version__}, "
        f"shapely={shapely.__version__}, "
        f"pyproj={pyproj.__version__}, "
        f"rasterstats={rasterstats.__version__}"
    )


def main() -> None:
    master_url = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.environ["MINIO_ROOT_USER"]
    minio_password = os.environ["MINIO_ROOT_PASSWORD"]
    minio_bucket = os.getenv("MINIO_BUCKET", "malaria-lake")

    pg_host = os.getenv("POSTGRES_HOST", "postgres")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = os.environ["PLATFORM_DB"]
    pg_user = os.environ["PLATFORM_DB_USER"]
    pg_password = os.environ["PLATFORM_DB_PASSWORD"]

    run_id = f"smoke-{create_run_id()}"
    s3_prefix = f"bronze/_smoke_test/{run_id}"
    s3_path = f"s3a://{minio_bucket}/{s3_prefix}"
    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"

    s3 = boto3.client(
        "s3",
        endpoint_url=minio_endpoint,
        aws_access_key_id=minio_user,
        aws_secret_access_key=minio_password,
        region_name="us-east-1",
    )
    ensure_bucket(s3, minio_bucket)

    spark = (
        SparkSession.builder.appName("t03-verify-connectivity")
        .master(master_url)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    try:
        # 1. Verify distributed execution + geospatial libraries on Spark workers
        versions = spark.sparkContext.parallelize([1, 2], numSlices=2).mapPartitions(check_worker_geolibs).collect()
        assert len(versions) == 2, f"Expected 2 worker partitions, got {len(versions)}"
        print(f"[OK] Spark workers geolibs verified ({len(versions)} partitions): {versions[0]}")

        # 2. Verify S3A Parquet write & read on MinIO
        sample_df = spark.createDataFrame(
            [(run_id, "CMR", 2024, 1234.5)],
            ["run_id", "iso3", "year", "cases_estimated"],
        )
        sample_df.write.mode("overwrite").parquet(s3_path)
        read_s3_df = spark.read.parquet(s3_path)
        s3_rows = read_s3_df.collect()
        assert len(s3_rows) == 1 and s3_rows[0]["run_id"] == run_id and s3_rows[0]["iso3"] == "CMR", (
            f"Unexpected S3 read result: {s3_rows}"
        )
        print(f"[OK] S3A write/read verified at {s3_path} (rows={len(s3_rows)})")

        # 3. Verify PostgreSQL JDBC write & read on ops.runs
        now_utc = datetime.now(timezone.utc)
        runs_schema = StructType(
            [
                StructField("run_id", StringType(), False),
                StructField("dag_run_id", StringType(), True),
                StructField("git_commit", StringType(), True),
                StructField("status", StringType(), False),
                StructField("sources", ArrayType(StringType()), False),
                StructField("started_at", TimestampType(), False),
                StructField("finished_at", TimestampType(), True),
                StructField("error_message", StringType(), True),
            ]
        )
        run_df = spark.createDataFrame(
            [(run_id, "t03_smoke", None, "success", ["smoke_test"], now_utc, now_utc, None)],
            schema=runs_schema,
        )
        (
            run_df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", "ops.runs")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        read_pg_df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", "ops.runs")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .load()
            .filter(F.col("run_id") == run_id)
        )
        pg_rows = read_pg_df.collect()
        assert len(pg_rows) == 1 and pg_rows[0]["status"] == "success", f"Unexpected PG read result: {pg_rows}"
        print(f"[OK] PostgreSQL JDBC write/read verified in ops.runs (run_id={run_id})")
    finally:
        spark.stop()
        cleanup_s3_prefix(s3, minio_bucket, s3_prefix)
        with psycopg2.connect(
            host=pg_host, port=int(pg_port), dbname=pg_db, user=pg_user, password=pg_password
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM ops.runs WHERE run_id = %s", (run_id,))
        print("[OK] Cleaned up smoke-test S3 object and PostgreSQL row")


if __name__ == "__main__":
    main()
