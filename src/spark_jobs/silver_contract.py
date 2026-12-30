"""Silver panel data contract, mapping loader, and validation helpers (T14).

This module intentionally avoids importing ``pyspark`` at top level so that
mapping parsing, ISO3 reference loading, and contract validation can be unit
tested cleanly without requiring a local JVM.
"""
from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

ISO3_PATTERN = re.compile(r"^[A-Z]{3}$")
YEAR_MIN = 1900
YEAR_MAX = 2200

# Exact column order matching infra/postgres/schema/02-platform-schema.sql
# (excluding server-side DEFAULT column ``loaded_at``).
PANEL_COLUMNS: tuple[str, ...] = (
    "run_id",
    "iso3",
    "country_name",
    "who_region",
    "year",
    "cases_estimated",
    "cases_reported",
    "incidence_per_1000_at_risk",
    "population",
    "rain_mm_mean",
    "temp_c_mean",
    "gdp_per_capita",
    "rural_share_pct",
    "health_spend_pct_gdp",
    "itn_coverage_pct",
)

PANEL_METRIC_COLUMNS: tuple[str, ...] = (
    "cases_estimated",
    "cases_reported",
    "incidence_per_1000_at_risk",
    "population",
    "rain_mm_mean",
    "temp_c_mean",
    "gdp_per_capita",
    "rural_share_pct",
    "health_spend_pct_gdp",
    "itn_coverage_pct",
)

NON_NEGATIVE_COLUMNS: tuple[str, ...] = (
    "cases_estimated",
    "cases_reported",
    "incidence_per_1000_at_risk",
    "population",
    "rain_mm_mean",
    "gdp_per_capita",
)

PERCENTAGE_COLUMNS: tuple[str, ...] = (
    "rural_share_pct",
    "health_spend_pct_gdp",
    "itn_coverage_pct",
)

INTEGER_METRIC_COLUMNS: frozenset[str] = frozenset({"cases_reported", "population"})

# Decimal precision/scale matching PostgreSQL DDL for silver.panel_country_year
DECIMAL_SPECS: dict[str, tuple[int, int]] = {
    "cases_estimated": (18, 4),
    "incidence_per_1000_at_risk": (12, 4),
    "rain_mm_mean": (12, 4),
    "temp_c_mean": (8, 4),
    "gdp_per_capita": (18, 4),
    "rural_share_pct": (7, 4),
    "health_spend_pct_gdp": (7, 4),
    "itn_coverage_pct": (7, 4),
}

SUPPORTED_FORMATS: frozenset[str] = frozenset({"who_gho_json", "json", "csv", "parquet"})

# Allowlisted platform tables for load_postgres.py (prevents arbitrary table injection)
ALLOWED_TARGET_TABLES: dict[str, tuple[str, ...]] = {
    "silver.panel_country_year": PANEL_COLUMNS,
}


def make_staging_table_name(target_table: str) -> str:
    """Return a safe, unique staging table identifier in the target schema."""
    if target_table not in ALLOWED_TARGET_TABLES:
        raise ValueError(
            f"Unsupported target table {target_table!r}; allowed: {sorted(ALLOWED_TARGET_TABLES)}"
        )
    schema, table = target_table.split(".", 1)
    return f"{schema}._stg_{table}_{uuid4().hex[:12]}"


@dataclass(frozen=True)
class CountryRef:
    iso3: str
    country_name: str
    who_region: str | None
    is_sovereign_state: bool


@dataclass(frozen=True)
class SourceMapping:
    source_id: str
    format: str
    target_column: str
    iso3_field: str = "iso3"
    year_field: str = "year"
    value_field: str = "value"
    items_key: str | None = None
    filters: dict[str, Any] = field(default_factory=dict)
    scale: float = 1.0
    offset: float = 0.0
    unit_source: str = ""
    unit_target: str = ""
    notes: str = ""


@dataclass(frozen=True)
class PanelMappingConfig:
    target_table: str
    country_ref_path: str
    sovereign_only: bool
    sources: tuple[SourceMapping, ...]


def normalize_iso3(value: Any) -> str | None:
    """Return uppercase 3-letter ISO3 code or None if invalid/missing."""
    if value is None:
        return None
    cleaned = str(value).strip().upper()
    if not ISO3_PATTERN.match(cleaned):
        return None
    return cleaned


def _resolve_repo_relative_path(file_path: str | Path) -> Path:
    """Resolve a path relative to CWD first, falling back to the repository root."""
    path = Path(file_path)
    if not path.is_file() and not path.is_absolute():
        repo_candidate = Path(__file__).resolve().parents[2] / path
        if repo_candidate.is_file():
            return repo_candidate
    return path


def load_country_reference(
    csv_path: str | Path,
    *,
    include_non_sovereign: bool = False,
) -> dict[str, CountryRef]:
    """Load harmonized country metadata from ``mappings/country_iso3.csv``."""
    path = _resolve_repo_relative_path(csv_path)
    if not path.is_file():
        raise FileNotFoundError(f"Country reference CSV not found: {path}")

    countries: dict[str, CountryRef] = {}
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames or "iso3" not in reader.fieldnames or "country_name" not in reader.fieldnames:
            raise ValueError(f"Country reference CSV {path} must contain 'iso3' and 'country_name' columns")
        for row in reader:
            iso3 = normalize_iso3(row.get("iso3"))
            if iso3 is None:
                continue
            sovereign_raw = str(row.get("is_sovereign_state", "true")).strip().lower()
            is_sovereign = sovereign_raw not in ("false", "0", "no")
            if not include_non_sovereign and not is_sovereign:
                continue
            country_name = str(row.get("country_name") or "").strip()
            if not country_name:
                raise ValueError(f"Empty country_name for iso3={iso3} in {path}")
            who_region_raw = str(row.get("who_region") or "").strip()
            countries[iso3] = CountryRef(
                iso3=iso3,
                country_name=country_name,
                who_region=who_region_raw or None,
                is_sovereign_state=is_sovereign,
            )

    if not countries:
        raise ValueError(f"Country reference CSV {path} produced 0 valid country entries")
    return countries


def load_panel_mapping(mapping_path: str | Path) -> PanelMappingConfig:
    """Load a Silver panel mapping file (JSON, or YAML if PyYAML is installed)."""
    path = _resolve_repo_relative_path(mapping_path)
    if not path.is_file():
        raise FileNotFoundError(f"Mapping file not found: {path}")

    raw_text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix == ".json":
        payload = json.loads(raw_text)
    elif suffix in (".yaml", ".yml"):
        try:
            import yaml  # type: ignore
        except ImportError as err:
            raise RuntimeError(
                f"Cannot load YAML mapping {path}: PyYAML is not installed. Use JSON or install PyYAML."
            ) from err
        payload = yaml.safe_load(raw_text)
    else:
        payload = json.loads(raw_text)

    if not isinstance(payload, dict):
        raise ValueError(f"Mapping file {path} must define a JSON/YAML object")

    target_table = str(payload.get("target_table") or "silver.panel_country_year").strip()
    if target_table not in ALLOWED_TARGET_TABLES:
        raise ValueError(f"Unsupported target_table {target_table!r}; allowed: {sorted(ALLOWED_TARGET_TABLES)}")

    ref_cfg = payload.get("country_reference") or {}
    country_ref_path = str(ref_cfg.get("path") or "mappings/country_iso3.csv")
    sovereign_only = bool(ref_cfg.get("sovereign_only", True))

    raw_sources = payload.get("sources")
    if not isinstance(raw_sources, list) or not raw_sources:
        raise ValueError(f"Mapping file {path} must define a non-empty 'sources' list")

    sources: list[SourceMapping] = []
    seen_ids: set[str] = set()
    seen_targets: set[str] = set()
    for item in raw_sources:
        if not isinstance(item, dict):
            raise ValueError(f"Each entry in 'sources' must be an object: {item!r}")
        source_id = str(item.get("source_id") or "").strip()
        if not source_id:
            raise ValueError("Source mapping entry is missing 'source_id'")
        if source_id in seen_ids:
            raise ValueError(f"Duplicate source_id in mapping: {source_id!r}")
        seen_ids.add(source_id)

        fmt = str(item.get("format") or "").strip().lower()
        if fmt not in SUPPORTED_FORMATS:
            raise ValueError(
                f"Source {source_id!r} has unsupported format {fmt!r}; expected one of {sorted(SUPPORTED_FORMATS)}"
            )

        target_col = str(item.get("target_column") or "").strip()
        if target_col not in PANEL_METRIC_COLUMNS:
            raise ValueError(
                f"Source {source_id!r} targets invalid column {target_col!r}; "
                f"allowed metric columns: {list(PANEL_METRIC_COLUMNS)}"
            )
        if target_col in seen_targets:
            raise ValueError(
                f"Duplicate target_column {target_col!r} in mapping (second source: {source_id!r})"
            )
        seen_targets.add(target_col)

        filters = item.get("filters") or {}
        if not isinstance(filters, dict):
            raise ValueError(f"Source {source_id!r} 'filters' must be a mapping")

        sources.append(
            SourceMapping(
                source_id=source_id,
                format=fmt,
                target_column=target_col,
                iso3_field=str(item.get("iso3_field") or "iso3"),
                year_field=str(item.get("year_field") or "year"),
                value_field=str(item.get("value_field") or "value"),
                items_key=item.get("items_key"),
                filters=filters,
                scale=float(item.get("scale", 1.0)),
                offset=float(item.get("offset", 0.0)),
                unit_source=str(item.get("unit_source") or ""),
                unit_target=str(item.get("unit_target") or ""),
                notes=str(item.get("notes") or ""),
            )
        )

    return PanelMappingConfig(
        target_table=target_table,
        country_ref_path=country_ref_path,
        sovereign_only=sovereign_only,
        sources=tuple(sources),
    )


def parse_numeric_value(raw: Any, *, scale: float = 1.0, offset: float = 0.0) -> float | None:
    """Convert raw numeric value to float applying ``scale`` and ``offset``.

    Missing / empty / NaN values return ``None`` (never silently coerced to ``0``).
    """
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise ValueError(f"Boolean value {raw!r} is not a valid numeric metric")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped or stripped.lower() in ("null", "none", "nan", "na", ""):
            return None
        val = float(stripped)
    else:
        val = float(raw)

    if math.isnan(val) or math.isinf(val):
        return None
    return val * scale + offset


def parse_year(raw: Any) -> int | None:
    """Parse a calendar year integer, returning None if blank."""
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise ValueError(f"Boolean value {raw!r} is not a valid year")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        val = float(stripped)
    else:
        val = float(raw)
    if math.isnan(val) or math.isinf(val) or not val.is_integer():
        raise ValueError(f"Invalid non-integer year: {raw!r}")
    return int(val)


def record_matches_filters(record: dict[str, Any], filters: dict[str, Any]) -> bool:
    """Return True if a raw record matches all equality/null filter conditions."""
    for key, expected in filters.items():
        actual = record.get(key)
        if expected is None:
            if actual is not None and str(actual).strip() != "":
                return False
        else:
            if actual is None:
                return False
            if str(actual).strip() != str(expected).strip():
                return False
    return True


def validate_panel_rows(rows: list[dict[str, Any]], *, expected_run_id: str | None = None) -> list[str]:
    """Validate rows against the ``silver.panel_country_year`` contract.

    Returns a list of non-blocking warnings (e.g., ``cases_reported > cases_estimated``).
    Raises ``ValueError`` on any contract violation.
    """
    errors: list[str] = []
    warnings: list[str] = []
    seen_keys: set[tuple[str, str, int]] = set()

    for idx, row in enumerate(rows):
        run_id = row.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            errors.append(f"Row {idx}: missing run_id")
            continue
        if expected_run_id is not None and run_id != expected_run_id:
            errors.append(f"Row {idx}: run_id {run_id!r} != expected {expected_run_id!r}")

        iso3 = row.get("iso3")
        if not isinstance(iso3, str) or not ISO3_PATTERN.match(iso3):
            errors.append(f"Row {idx}: invalid iso3 {iso3!r}")

        country_name = row.get("country_name")
        if not isinstance(country_name, str) or not country_name.strip():
            errors.append(f"Row {idx}: missing country_name for iso3={iso3!r}")

        year = row.get("year")
        if not isinstance(year, int) or isinstance(year, bool) or not (YEAR_MIN <= year <= YEAR_MAX):
            errors.append(f"Row {idx}: invalid year {year!r} (must be integer in {YEAR_MIN}..{YEAR_MAX})")

        if isinstance(iso3, str) and isinstance(year, int):
            key = (run_id, iso3, year)
            if key in seen_keys:
                errors.append(f"Row {idx}: duplicate primary key (run_id={run_id!r}, iso3={iso3!r}, year={year})")
            seen_keys.add(key)

        for col in NON_NEGATIVE_COLUMNS:
            val = row.get(col)
            if val is not None and float(val) < 0:
                errors.append(f"Row {idx} ({iso3}, {year}): {col}={val} must be >= 0")

        for col in PERCENTAGE_COLUMNS:
            val = row.get(col)
            if val is not None and not (0.0 <= float(val) <= 100.0):
                errors.append(f"Row {idx} ({iso3}, {year}): {col}={val} must be in [0, 100]")

        est = row.get("cases_estimated")
        rep = row.get("cases_reported")
        if est is not None and rep is not None and float(rep) > float(est):
            warnings.append(
                f"cases_reported ({rep}) > cases_estimated ({est}) for iso3={iso3}, year={year}"
            )

    if errors:
        sample = "; ".join(errors[:10])
        suffix = f" (+{len(errors) - 10} more)" if len(errors) > 10 else ""
        raise ValueError(f"Silver panel contract validation failed ({len(errors)} error(s)): {sample}{suffix}")

    return warnings
