"""Core geospatial zonal statistics and per-file checkpointing utilities (T13).

This module is intentionally free of Spark imports so it can be unit-tested
directly with pytest and imported cleanly on Spark workers.
"""
from __future__ import annotations

import csv
import glob
import hashlib
import io
import json
import os
import re
import socket
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

import boto3
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
from botocore.exceptions import ClientError
from pyproj import CRS, Transformer
from rasterio.mask import mask as rasterio_mask
from shapely.geometry import mapping, shape
from shapely.ops import transform as shapely_transform

ISO3_RE = re.compile(r"^[A-Z]{3}$")
DEFAULT_ISO3_FIELDS = ("shapeGroup", "iso3", "ISO3", "ISO_A3", "ADM0_A3", "iso_a3")
DEFAULT_NAME_FIELDS = ("shapeName", "country_name", "NAME", "name", "ADMIN")
DEFAULT_YEAR_REGEX = r"(?<![A-Za-z0-9])(19\d{2}|20\d{2})(?![A-Za-z0-9])"
RASTER_EXTENSIONS = (".tif", ".tiff")

ZONAL_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("iso3", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("month", pa.int32(), nullable=True),
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("metric", pa.string(), nullable=False),
        pa.field("unit", pa.string(), nullable=False),
        pa.field("pixel_count", pa.int64(), nullable=False),
        pa.field("stat_sum", pa.float64(), nullable=True),
        pa.field("stat_mean", pa.float64(), nullable=True),
        pa.field("stat_min", pa.float64(), nullable=True),
        pa.field("stat_max", pa.float64(), nullable=True),
        pa.field("nodata_used", pa.float64(), nullable=True),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("file_id", pa.string(), nullable=False),
        pa.field("computed_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def _validate_year(year: int, context: str) -> int:
    if not (1900 <= year <= 2100):
        raise ValueError(f"Year {year} out of expected range [1900, 2100] ({context})")
    return year


def _validate_month(month: int | None, context: str) -> int | None:
    if month is None:
        return None
    if not (1 <= month <= 12):
        raise ValueError(f"Month {month} out of expected range [1, 12] ({context})")
    return month


def _validate_optional_iso3(iso3: str | None, context: str) -> str | None:
    if iso3 is None:
        return None
    normalized = str(iso3).strip().upper()
    if not ISO3_RE.match(normalized):
        raise ValueError(f"Invalid ISO3 code {iso3!r} ({context})")
    return normalized


@dataclass(frozen=True)
class RasterTask:
    """Single raster unit of work distributed to a Spark worker."""

    file_id: str
    uri: str
    source_id: str
    metric: str
    unit: str
    year: int
    month: int | None = None
    iso3: str | None = None
    nodata: float | None = None
    min_valid: float | None = None
    max_valid: float | None = None
    all_touched: bool = False

    def __post_init__(self) -> None:
        _validate_year(int(self.year), f"task {self.file_id}")
        _validate_month(self.month, f"task {self.file_id}")
        if self.iso3 is not None:
            normalized = _validate_optional_iso3(self.iso3, f"task {self.file_id}")
            object.__setattr__(self, "iso3", normalized)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RasterTask:
        return cls(
            file_id=str(data["file_id"]),
            uri=str(data["uri"]),
            source_id=str(data["source_id"]),
            metric=str(data["metric"]),
            unit=str(data["unit"]),
            year=int(data["year"]),
            month=None if data.get("month") is None else int(data["month"]),
            iso3=None if data.get("iso3") is None else str(data["iso3"]),
            nodata=None if data.get("nodata") is None else float(data["nodata"]),
            min_valid=None if data.get("min_valid") is None else float(data["min_valid"]),
            max_valid=None if data.get("max_valid") is None else float(data["max_valid"]),
            all_touched=bool(data.get("all_touched", False)),
        )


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
    cfg = dict(build_s3_config_from_env())
    if s3_config:
        cfg.update({k: v for k, v in s3_config.items() if v is not None})
    return boto3.client("s3", **cfg)


def ensure_s3_bucket(s3_client, bucket: str) -> None:
    """Create the target S3/MinIO bucket if it does not already exist."""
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


def _sanitize_token(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value.strip())
    return cleaned.strip("_") or "item"


def make_file_id(
    source_id: str,
    year: int,
    uri: str,
    *,
    metric: str | None = None,
    unit: str | None = None,
    month: int | None = None,
    iso3: str | None = None,
    nodata: float | None = None,
    min_valid: float | None = None,
    max_valid: float | None = None,
    all_touched: bool = False,
) -> str:
    """Build a deterministic, parameter-aware per-file checkpoint identifier."""
    s3_parts = parse_s3_uri(uri)
    basename = os.path.basename(s3_parts[1] if s3_parts else uri)
    stem = os.path.splitext(basename)[0]
    fingerprint_payload = json.dumps(
        {
            "uri": uri,
            "source_id": source_id,
            "year": int(year),
            "month": month,
            "iso3": iso3.upper() if iso3 else None,
            "metric": metric,
            "unit": unit,
            "nodata": nodata,
            "min_valid": min_valid,
            "max_valid": max_valid,
            "all_touched": bool(all_touched),
        },
        sort_keys=True,
    )
    digest = hashlib.sha256(fingerprint_payload.encode("utf-8")).hexdigest()[:10]
    return f"{_sanitize_token(source_id)}_{year}_{_sanitize_token(stem)}_{digest}"


def compute_task_checkpoint_signature(
    task: RasterTask, boundary_iso3s: list[str] | tuple[str, ...]
) -> str:
    """Compute a deterministic SHA-256 signature of task parameters and target ISO3 scope."""
    effective_iso3s = [task.iso3] if task.iso3 else sorted(boundary_iso3s)
    payload = json.dumps(
        {
            "uri": task.uri,
            "source_id": task.source_id,
            "metric": task.metric,
            "unit": task.unit,
            "year": int(task.year),
            "month": task.month,
            "iso3": task.iso3,
            "nodata": task.nodata,
            "min_valid": task.min_valid,
            "max_valid": task.max_valid,
            "all_touched": bool(task.all_touched),
            "boundary_iso3s": effective_iso3s,
        },
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def extract_year_from_uri(uri: str, year_regex: str = DEFAULT_YEAR_REGEX) -> int:
    """Extract a unique 4-digit calendar year from the raster filename."""
    s3_parts = parse_s3_uri(uri)
    basename = os.path.basename(s3_parts[1] if s3_parts else uri)
    raw_matches = re.findall(year_regex, basename)
    tokens: list[str] = []
    for match in raw_matches:
        if isinstance(match, tuple):
            token = next((part for part in match if part), "")
        else:
            token = match
        if token:
            tokens.append(token)

    distinct_years = sorted({int(tok) for tok in tokens})
    if not distinct_years:
        raise ValueError(
            f"Could not extract year from {basename!r} using pattern {year_regex!r}"
        )
    if len(distinct_years) > 1:
        raise ValueError(
            f"Ambiguous years {distinct_years} found in {basename!r} using pattern "
            f"{year_regex!r}; specify --year-regex or explicit 'year' in manifest"
        )
    return _validate_year(distinct_years[0], basename)


def load_iso3_allowlist(
    iso3_filter: str | None, *, include_non_sovereign: bool = False
) -> set[str] | None:
    """Parse an ISO3 allowlist from comma-separated codes or a CSV with an ``iso3`` column.

    When reading a CSV containing ``is_sovereign_state`` (such as
    ``mappings/country_iso3.csv``), non-sovereign territories (``false``) are
    excluded by default unless ``include_non_sovereign=True``.
    """
    if not iso3_filter:
        return None

    raw = iso3_filter.strip()
    if not raw:
        return None

    candidate_path = Path(raw)
    looks_like_path = "/" in raw or "\\" in raw or raw.lower().endswith(".csv")
    if candidate_path.is_file() or looks_like_path:
        if not candidate_path.is_file():
            raise FileNotFoundError(f"ISO3 allowlist file not found: {candidate_path}")
        codes: set[str] = set()
        with candidate_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or "iso3" not in reader.fieldnames:
                raise ValueError(f"CSV allowlist {candidate_path} must contain an 'iso3' column")
            has_sovereign_col = "is_sovereign_state" in reader.fieldnames
            for line_no, row in enumerate(reader, start=2):
                if has_sovereign_col and not include_non_sovereign:
                    sovereign_flag = (row.get("is_sovereign_state") or "").strip().lower()
                    if sovereign_flag == "false":
                        continue
                code = (row.get("iso3") or "").strip().upper()
                if not code:
                    continue
                if not ISO3_RE.match(code):
                    raise ValueError(
                        f"Invalid ISO3 value {code!r} at line {line_no} of {candidate_path}"
                    )
                codes.add(code)
        if not codes:
            raise ValueError(f"No valid ISO3 codes found in {candidate_path}")
        return codes

    codes = {part.strip().upper() for part in raw.split(",") if part.strip()}
    invalid = sorted(c for c in codes if not ISO3_RE.match(c))
    if invalid:
        raise ValueError(f"Invalid ISO3 codes in filter: {invalid}")
    return codes or None


def load_boundaries(
    boundaries_uri: str,
    *,
    iso3_field: str | None = None,
    iso3_allowlist: set[str] | None = None,
    s3_config: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Load country polygons from GeoJSON (local or S3) without Fiona path issues.

    Returns lightweight JSON-serializable dicts suitable for ``SparkContext.broadcast``.
    """
    s3_parts = parse_s3_uri(boundaries_uri)
    if s3_parts is not None:
        bucket, key = s3_parts
        s3 = make_s3_client(s3_config)
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        geojson = json.loads(raw)
    else:
        with open(boundaries_uri, "r", encoding="utf-8") as handle:
            geojson = json.load(handle)

    features = geojson.get("features")
    if not isinstance(features, list) or not features:
        raise ValueError(f"GeoJSON at {boundaries_uri!r} contains no features")

    candidate_fields = (iso3_field,) if iso3_field else DEFAULT_ISO3_FIELDS
    boundaries: list[dict[str, Any]] = []
    seen_iso3: set[str] = set()

    for idx, feat in enumerate(features):
        props = feat.get("properties") or {}
        geom = feat.get("geometry")
        if not geom:
            continue

        raw_iso3 = None
        for field in candidate_fields:
            if field and props.get(field) is not None and str(props[field]).strip():
                raw_iso3 = str(props[field]).strip().upper()
                break

        if iso3_allowlist is not None:
            if not raw_iso3 or raw_iso3 not in iso3_allowlist:
                continue

        if not raw_iso3 or not ISO3_RE.match(raw_iso3):
            raise ValueError(
                f"Feature #{idx} in {boundaries_uri!r} has missing or invalid ISO3 "
                f"(checked fields {candidate_fields}): {raw_iso3!r}"
            )
        if raw_iso3 in seen_iso3:
            raise ValueError(
                f"Duplicate ISO3 {raw_iso3!r} in boundaries file {boundaries_uri!r}; "
                "dissolve polygons per country before running zonal_stats"
            )
        seen_iso3.add(raw_iso3)

        country_name = None
        for name_field in DEFAULT_NAME_FIELDS:
            if props.get(name_field):
                country_name = str(props[name_field]).strip()
                break

        boundaries.append(
            {
                "iso3": raw_iso3,
                "country_name": country_name,
                "geometry": geom,
                "crs": "EPSG:4326",
            }
        )

    if not boundaries:
        raise ValueError(
            f"No boundary features matched after filtering (uri={boundaries_uri!r}, "
            f"allowlist={sorted(iso3_allowlist) if iso3_allowlist else None})"
        )
    return sorted(boundaries, key=lambda item: item["iso3"])


def _expand_single_input(
    input_spec: str, *, s3_config: dict[str, str] | None = None
) -> list[str]:
    """Expand a local file, directory, glob pattern, or S3 prefix into raster URIs."""
    s3_parts = parse_s3_uri(input_spec)
    if s3_parts is not None:
        bucket, key = s3_parts
        scheme = "s3a" if input_spec.startswith("s3a://") else "s3"
        if key.lower().endswith(RASTER_EXTENSIONS):
            return [input_spec]
        s3 = make_s3_client(s3_config)
        paginator = s3.get_paginator("list_objects_v2")
        found: list[str] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=key):
            for obj in page.get("Contents", []):
                obj_key = obj["Key"]
                if obj_key.lower().endswith(RASTER_EXTENSIONS):
                    found.append(f"{scheme}://{bucket}/{obj_key}")
        return sorted(found)

    path = Path(input_spec)
    if path.is_file():
        return [str(path.resolve())]
    if path.is_dir():
        return sorted(
            str(p.resolve())
            for p in path.rglob("*")
            if p.is_file() and p.suffix.lower() in RASTER_EXTENSIONS
        )
    matched = sorted(
        str(Path(p).resolve())
        for p in glob.glob(input_spec, recursive=True)
        if Path(p).is_file() and Path(p).suffix.lower() in RASTER_EXTENSIONS
    )
    return matched


def discover_raster_tasks(
    inputs: list[str],
    *,
    source_id: str,
    metric: str,
    unit: str,
    year_regex: str = DEFAULT_YEAR_REGEX,
    month: int | None = None,
    iso3: str | None = None,
    nodata: float | None = None,
    min_valid: float | None = None,
    max_valid: float | None = None,
    all_touched: bool = False,
    s3_config: dict[str, str] | None = None,
) -> list[RasterTask]:
    """Build deterministic ``RasterTask`` descriptors from CLI inputs."""
    uris: list[str] = []
    seen: set[str] = set()
    for spec in inputs:
        for uri in _expand_single_input(spec, s3_config=s3_config):
            if uri not in seen:
                seen.add(uri)
                uris.append(uri)

    if not uris:
        raise ValueError(f"No GeoTIFF rasters found for inputs: {inputs}")

    tasks: list[RasterTask] = []
    for uri in sorted(uris):
        year = extract_year_from_uri(uri, year_regex=year_regex)
        tasks.append(
            RasterTask(
                file_id=make_file_id(
                    source_id,
                    year,
                    uri,
                    metric=metric,
                    unit=unit,
                    month=month,
                    iso3=iso3,
                    nodata=nodata,
                    min_valid=min_valid,
                    max_valid=max_valid,
                    all_touched=all_touched,
                ),
                uri=uri,
                source_id=source_id,
                metric=metric,
                unit=unit,
                year=year,
                month=month,
                iso3=iso3,
                nodata=nodata,
                min_valid=min_valid,
                max_valid=max_valid,
                all_touched=all_touched,
            )
        )
    return tasks


def load_tasks_from_manifest(
    manifest_path: str, *, s3_config: dict[str, str] | None = None
) -> list[RasterTask]:
    """Load raster tasks from a JSON manifest file.

    Supported entry keys:
    - ``uri`` (or ``inputs`` list/prefix), ``source_id``, ``metric``, ``unit``
    - optional: ``year`` (otherwise extracted via ``year_regex``), ``month``,
      ``iso3`` (scope country-specific rasters to a single boundary), ``nodata``,
      ``min_valid``, ``max_valid``, ``all_touched``, ``file_id``
    """
    with open(manifest_path, "r", encoding="utf-8") as handle:
        payload = json.load(handle)

    entries = payload["rasters"] if isinstance(payload, dict) else payload
    if not isinstance(entries, list) or not entries:
        raise ValueError(f"Manifest {manifest_path!r} must contain a non-empty list of rasters")

    tasks: list[RasterTask] = []
    for entry in entries:
        source_id = str(entry["source_id"])
        metric = str(entry["metric"])
        unit = str(entry["unit"])
        year_regex = str(entry.get("year_regex", DEFAULT_YEAR_REGEX))
        month = None if entry.get("month") is None else _validate_month(int(entry["month"]), manifest_path)
        iso3 = _validate_optional_iso3(entry.get("iso3"), manifest_path)
        nodata = None if entry.get("nodata") is None else float(entry["nodata"])
        min_valid = None if entry.get("min_valid") is None else float(entry["min_valid"])
        max_valid = None if entry.get("max_valid") is None else float(entry["max_valid"])
        all_touched = bool(entry.get("all_touched", False))

        if "uri" in entry:
            uri = str(entry["uri"])
            year = (
                _validate_year(int(entry["year"]), f"{manifest_path}:{uri}")
                if entry.get("year") is not None
                else extract_year_from_uri(uri, year_regex=year_regex)
            )
            file_id = str(
                entry.get("file_id")
                or make_file_id(
                    source_id,
                    year,
                    uri,
                    metric=metric,
                    unit=unit,
                    month=month,
                    iso3=iso3,
                    nodata=nodata,
                    min_valid=min_valid,
                    max_valid=max_valid,
                    all_touched=all_touched,
                )
            )
            tasks.append(
                RasterTask(
                    file_id=file_id,
                    uri=uri,
                    source_id=source_id,
                    metric=metric,
                    unit=unit,
                    year=year,
                    month=month,
                    iso3=iso3,
                    nodata=nodata,
                    min_valid=min_valid,
                    max_valid=max_valid,
                    all_touched=all_touched,
                )
            )
        elif "inputs" in entry:
            raw_inputs = entry["inputs"]
            input_list = [raw_inputs] if isinstance(raw_inputs, str) else list(raw_inputs)
            tasks.extend(
                discover_raster_tasks(
                    input_list,
                    source_id=source_id,
                    metric=metric,
                    unit=unit,
                    year_regex=year_regex,
                    month=month,
                    iso3=iso3,
                    nodata=nodata,
                    min_valid=min_valid,
                    max_valid=max_valid,
                    all_touched=all_touched,
                    s3_config=s3_config,
                )
            )
        else:
            raise ValueError(f"Manifest entry must define 'uri' or 'inputs': {entry!r}")

    return tasks


def _compute_on_local_raster(
    local_path: str,
    task: RasterTask,
    boundaries: list[dict[str, Any]],
    *,
    run_id: str,
) -> list[dict[str, Any]]:
    computed_at = datetime.now(timezone.utc)
    s3_parts = parse_s3_uri(task.uri)
    source_file = os.path.basename(s3_parts[1] if s3_parts else task.uri)

    target_boundaries = boundaries
    if task.iso3 is not None:
        target_boundaries = [b for b in boundaries if b["iso3"] == task.iso3]
        if not target_boundaries:
            raise ValueError(
                f"Task {task.file_id!r} targets ISO3 {task.iso3!r}, which is absent from loaded boundaries"
            )

    rows: list[dict[str, Any]] = []
    with rasterio.open(local_path) as src:
        effective_nodata = task.nodata if task.nodata is not None else src.nodata
        raster_crs = CRS.from_user_input(src.crs) if src.crs is not None else CRS.from_epsg(4326)
        transformers: dict[str, Transformer | None] = {}

        for boundary in target_boundaries:
            iso3 = boundary["iso3"]
            geom = shape(boundary["geometry"])
            b_crs_str = boundary.get("crs", "EPSG:4326")
            if b_crs_str not in transformers:
                b_crs = CRS.from_user_input(b_crs_str)
                transformers[b_crs_str] = (
                    None
                    if b_crs == raster_crs
                    else Transformer.from_crs(b_crs, raster_crs, always_xy=True)
                )
            transformer = transformers[b_crs_str]
            if transformer is not None:
                geom = shapely_transform(transformer.transform, geom)

            try:
                masked_arr, _ = rasterio_mask(
                    src,
                    [mapping(geom)],
                    crop=True,
                    filled=False,
                    nodata=effective_nodata,
                    all_touched=task.all_touched,
                    indexes=[1],
                )
            except ValueError as exc:
                if "overlap" not in str(exc).lower():
                    raise
                # Polygon does not overlap raster extent: emit NULL stats (never 0).
                rows.append(
                    {
                        "run_id": run_id,
                        "iso3": iso3,
                        "year": int(task.year),
                        "month": task.month,
                        "source_id": task.source_id,
                        "metric": task.metric,
                        "unit": task.unit,
                        "pixel_count": 0,
                        "stat_sum": None,
                        "stat_mean": None,
                        "stat_min": None,
                        "stat_max": None,
                        "nodata_used": None if effective_nodata is None else float(effective_nodata),
                        "source_file": source_file,
                        "file_id": task.file_id,
                        "computed_at": computed_at,
                    }
                )
                continue

            band = masked_arr[0] if masked_arr.ndim == 3 else masked_arr
            valid = band.compressed() if np.ma.isMaskedArray(band) else band.ravel()
            valid = valid.astype(np.float64, copy=False)
            valid = valid[np.isfinite(valid)]

            if effective_nodata is not None and not np.isnan(effective_nodata):
                valid = valid[valid != float(effective_nodata)]
            if task.min_valid is not None:
                valid = valid[valid >= task.min_valid]
            if task.max_valid is not None:
                valid = valid[valid <= task.max_valid]

            if valid.size == 0:
                pixel_count = 0
                stat_sum = None
                stat_mean = None
                stat_min = None
                stat_max = None
            else:
                pixel_count = int(valid.size)
                stat_sum = float(np.sum(valid))
                stat_mean = float(np.mean(valid))
                stat_min = float(np.min(valid))
                stat_max = float(np.max(valid))

            rows.append(
                {
                    "run_id": run_id,
                    "iso3": iso3,
                    "year": int(task.year),
                    "month": task.month,
                    "source_id": task.source_id,
                    "metric": task.metric,
                    "unit": task.unit,
                    "pixel_count": pixel_count,
                    "stat_sum": stat_sum,
                    "stat_mean": stat_mean,
                    "stat_min": stat_min,
                    "stat_max": stat_max,
                    "nodata_used": None if effective_nodata is None else float(effective_nodata),
                    "source_file": source_file,
                    "file_id": task.file_id,
                    "computed_at": computed_at,
                }
            )
    return rows


def compute_zonal_stats_for_raster(
    task: RasterTask,
    boundaries: list[dict[str, Any]],
    *,
    run_id: str,
    s3_config: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Compute zonal statistics for one raster across all target country boundaries."""
    s3_parts = parse_s3_uri(task.uri)
    if s3_parts is not None:
        bucket, key = s3_parts
        s3 = make_s3_client(s3_config)
        with tempfile.TemporaryDirectory(prefix="zonal_raster_") as tmp_dir:
            local_raster = os.path.join(tmp_dir, os.path.basename(key) or "raster.tif")
            s3.download_file(bucket, key, local_raster)
            return _compute_on_local_raster(local_raster, task, boundaries, run_id=run_id)
    return _compute_on_local_raster(task.uri, task, boundaries, run_id=run_id)


def rows_to_arrow_table(rows: list[dict[str, Any]]) -> pa.Table:
    """Convert zonal stats row dicts into a strongly typed PyArrow table."""
    columns: dict[str, list[Any]] = {field.name: [] for field in ZONAL_ARROW_SCHEMA}
    for row in rows:
        for field in ZONAL_ARROW_SCHEMA:
            columns[field.name].append(row[field.name])
    return pa.Table.from_pydict(columns, schema=ZONAL_ARROW_SCHEMA)


class CheckpointStore:
    """Per-file checkpoint & Parquet part store supporting local FS and S3/MinIO."""

    def __init__(self, base_uri: str, *, s3_config: dict[str, str] | None = None) -> None:
        self.base_uri = base_uri.rstrip("/")
        self.s3_config = s3_config
        self._s3_parts = parse_s3_uri(self.base_uri)

    @property
    def is_s3(self) -> bool:
        return self._s3_parts is not None

    def _s3_key(self, *parts: str) -> str:
        assert self._s3_parts is not None
        prefix = self._s3_parts[1].strip("/")
        suffix = "/".join(p.strip("/") for p in parts if p)
        if prefix and suffix:
            return f"{prefix}/{suffix}"
        return prefix or suffix

    def data_parquet_uri(self, file_id: str) -> str:
        """Return a Spark-compatible URI (always ``s3a://`` for S3) for the file Parquet."""
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            return f"s3a://{bucket}/{self._s3_key(file_id, 'data.parquet')}"
        return str(Path(self.base_uri) / file_id / "data.parquet")

    def done_marker_uri(self, file_id: str) -> str:
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            return f"s3a://{bucket}/{self._s3_key(file_id, '_DONE.json')}"
        return str(Path(self.base_uri) / file_id / "_DONE.json")

    def is_done(self, file_id: str) -> bool:
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            s3 = make_s3_client(self.s3_config)
            try:
                s3.head_object(Bucket=bucket, Key=self._s3_key(file_id, "_DONE.json"))
                return True
            except ClientError as err:
                code = str(err.response.get("Error", {}).get("Code", ""))
                if code in ("404", "NoSuchKey", "NotFound"):
                    return False
                raise
        return (Path(self.base_uri) / file_id / "_DONE.json").is_file()

    def read_done_metadata(self, file_id: str) -> dict[str, Any] | None:
        """Read ``_DONE.json`` metadata for ``file_id``, or return ``None`` if absent."""
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            s3 = make_s3_client(self.s3_config)
            try:
                raw = s3.get_object(
                    Bucket=bucket, Key=self._s3_key(file_id, "_DONE.json")
                )["Body"].read().decode("utf-8")
                return json.loads(raw)
            except ClientError as err:
                code = str(err.response.get("Error", {}).get("Code", ""))
                if code in ("404", "NoSuchKey", "NotFound", "NoSuchBucket"):
                    return None
                raise

        marker_path = Path(self.base_uri) / file_id / "_DONE.json"
        if not marker_path.is_file():
            return None
        return json.loads(marker_path.read_text(encoding="utf-8"))

    def list_done_file_ids(self) -> set[str]:
        done: set[str] = set()
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            prefix = self._s3_key()
            if prefix:
                prefix = f"{prefix}/"
            s3 = make_s3_client(self.s3_config)
            paginator = s3.get_paginator("list_objects_v2")
            try:
                for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                    for obj in page.get("Contents", []):
                        key = obj["Key"]
                        if key.endswith("/_DONE.json"):
                            rel = key[len(prefix) :] if prefix else key
                            parts = rel.split("/")
                            if len(parts) == 2 and parts[1] == "_DONE.json":
                                done.add(parts[0])
            except ClientError as err:
                code = str(err.response.get("Error", {}).get("Code", ""))
                if code in ("404", "NoSuchBucket"):
                    return set()
                raise
            return done

        base = Path(self.base_uri)
        if not base.exists():
            return done
        for child in base.iterdir():
            if child.is_dir() and (child / "_DONE.json").is_file():
                done.add(child.name)
        return done

    def is_done_with_signature(self, file_id: str, expected_signature: str) -> bool:
        """Return True only when ``_DONE.json`` exists and matches ``expected_signature``."""
        meta = self.read_done_metadata(file_id)
        if not isinstance(meta, dict):
            return False
        return meta.get("signature") == expected_signature

    def write_file_result(
        self,
        file_id: str,
        rows: list[dict[str, Any]],
        *,
        source_file: str,
        run_id: str,
        signature: str | None = None,
    ) -> str:
        """Write ``data.parquet`` first, then commit ``_DONE.json`` for crash-safe resume."""
        table = rows_to_arrow_table(rows)
        marker_payload = json.dumps(
            {
                "file_id": file_id,
                "source_file": source_file,
                "run_id": run_id,
                "signature": signature,
                "row_count": len(rows),
                "worker_host": socket.gethostname(),
                "completed_at": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        ).encode("utf-8")

        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            s3 = make_s3_client(self.s3_config)
            ensure_s3_bucket(s3, bucket)
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            s3.put_object(
                Bucket=bucket,
                Key=self._s3_key(file_id, "data.parquet"),
                Body=buf.getvalue(),
                ContentType="application/octet-stream",
            )
            s3.put_object(
                Bucket=bucket,
                Key=self._s3_key(file_id, "_DONE.json"),
                Body=marker_payload,
                ContentType="application/json",
            )
            return self.data_parquet_uri(file_id)

        target_dir = Path(self.base_uri) / file_id
        target_dir.mkdir(parents=True, exist_ok=True)
        unique_suffix = f"{os.getpid()}.{uuid4().hex[:8]}.tmp"

        tmp_parquet = target_dir / f"data.parquet.{unique_suffix}"
        final_parquet = target_dir / "data.parquet"
        pq.write_table(table, tmp_parquet, compression="snappy")
        os.replace(tmp_parquet, final_parquet)

        tmp_marker = target_dir / f"_DONE.json.{unique_suffix}"
        final_marker = target_dir / "_DONE.json"
        tmp_marker.write_bytes(marker_payload)
        os.replace(tmp_marker, final_marker)
        return str(final_parquet)

    def read_table(self, file_ids: list[str]) -> pa.Table:
        """Read and concatenate per-file Parquet parts (used in local tests/tools)."""
        tables: list[pa.Table] = []
        if self._s3_parts is not None:
            bucket = self._s3_parts[0]
            s3 = make_s3_client(self.s3_config)
            for file_id in file_ids:
                raw = s3.get_object(
                    Bucket=bucket, Key=self._s3_key(file_id, "data.parquet")
                )["Body"].read()
                tables.append(pq.read_table(io.BytesIO(raw)))
        else:
            for file_id in file_ids:
                tables.append(pq.read_table(Path(self.base_uri) / file_id / "data.parquet"))
        if not tables:
            return rows_to_arrow_table([])
        return pa.concat_tables(tables)


def process_raster_task(
    task: RasterTask,
    boundaries: list[dict[str, Any]],
    *,
    run_id: str,
    checkpoint_dir: str,
    s3_config: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Compute zonal stats for one raster and persist its per-file checkpoint."""
    host = socket.gethostname()
    store = CheckpointStore(checkpoint_dir, s3_config=s3_config)
    boundary_iso3s = [b["iso3"] for b in boundaries]
    signature = compute_task_checkpoint_signature(task, boundary_iso3s)
    try:
        rows = compute_zonal_stats_for_raster(
            task, boundaries, run_id=run_id, s3_config=s3_config
        )
        s3_parts = parse_s3_uri(task.uri)
        source_file = os.path.basename(s3_parts[1] if s3_parts else task.uri)
        parquet_uri = store.write_file_result(
            task.file_id,
            rows,
            source_file=source_file,
            run_id=run_id,
            signature=signature,
        )
        return {
            "file_id": task.file_id,
            "uri": task.uri,
            "status": "processed",
            "row_count": len(rows),
            "parquet_uri": parquet_uri,
            "worker_host": host,
            "error": None,
        }
    except Exception as exc:  # pragma: no cover - surfaced in worker status
        return {
            "file_id": task.file_id,
            "uri": task.uri,
            "status": "failed",
            "row_count": 0,
            "parquet_uri": None,
            "worker_host": host,
            "error": f"{type(exc).__name__}: {exc}",
        }
