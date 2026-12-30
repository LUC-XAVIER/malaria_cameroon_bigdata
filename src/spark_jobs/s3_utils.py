"""Lightweight, GDAL-free S3/MinIO URI and client helpers for Spark jobs."""
from __future__ import annotations

import os
from urllib.parse import urlparse


def parse_s3_uri(uri: str) -> tuple[str, str] | None:
    """Parse ``s3://bucket/key`` or ``s3a://bucket/key`` into ``(bucket, key)``."""
    if not uri.startswith(("s3://", "s3a://")):
        return None
    parsed = urlparse(uri)
    bucket = parsed.netloc
    key = parsed.path.lstrip("/")
    if not bucket:
        raise ValueError(f"Invalid S3 URI (missing bucket): {uri!r}")
    return bucket, key


def to_spark_s3a_uri(uri: str) -> str:
    """Normalize ``s3://`` URIs to ``s3a://`` for Hadoop/Spark S3AFileSystem."""
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def build_s3_config_from_env() -> dict[str, str]:
    """Capture S3/MinIO connection settings so workers can use them explicitly."""
    cfg: dict[str, str] = {}
    if os.getenv("MINIO_ENDPOINT"):
        cfg["endpoint_url"] = os.environ["MINIO_ENDPOINT"]
    if os.getenv("MINIO_ROOT_USER"):
        cfg["aws_access_key_id"] = os.environ["MINIO_ROOT_USER"]
    if os.getenv("MINIO_ROOT_PASSWORD"):
        cfg["aws_secret_access_key"] = os.environ["MINIO_ROOT_PASSWORD"]
    cfg["region_name"] = os.getenv("AWS_REGION", "us-east-1")
    return cfg


def make_s3_client(s3_config: dict[str, str] | None = None):
    """Create a boto3 S3 client configured for MinIO or AWS."""
    import boto3

    cfg = dict(build_s3_config_from_env())
    if s3_config:
        cfg.update({k: v for k, v in s3_config.items() if v is not None})
    return boto3.client("s3", **cfg)


def ensure_s3_bucket(s3_client, bucket: str) -> None:
    """Create the target S3/MinIO bucket if it does not already exist."""
    from botocore.exceptions import ClientError

    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as err:
        code = str(err.response.get("Error", {}).get("Code", ""))
        if code not in ("404", "NoSuchBucket"):
            raise
        try:
            s3_client.create_bucket(Bucket=bucket)
        except ClientError as create_err:
            create_code = str(create_err.response.get("Error", {}).get("Code", ""))
            if create_code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
