"""Unit and Spark tests for T14 Silver clean_join and idempotent load_postgres."""
from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from spark_jobs.silver_contract import (
    PANEL_COLUMNS,
    load_country_reference,
    load_panel_mapping,
    normalize_iso3,
    parse_numeric_value,
    parse_year,
    record_matches_filters,
    validate_panel_rows,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MAPPING_PATH = REPO_ROOT / "mappings" / "silver_panel_mapping.json"
COUNTRY_CSV_PATH = REPO_ROOT / "mappings" / "country_iso3.csv"
SAMPLE_PANEL_PATH = REPO_ROOT / "docs" / "samples" / "sample_panel_country_year.json"


def test_default_mapping_and_country_reference_load() -> None:
    cfg = load_panel_mapping(DEFAULT_MAPPING_PATH)
    assert cfg.target_table == "silver.panel_country_year"
    assert cfg.sovereign_only is True
    source_ids = {s.source_id for s in cfg.sources}
    assert {
        "who_malaria_est_cases",
        "who_malaria_conf_cases",
        "who_malaria_est_incidence",
        "who_malaria_itn_coverage",
    }.issubset(source_ids)

    countries = load_country_reference(COUNTRY_CSV_PATH, include_non_sovereign=False)
    assert "CMR" in countries
    assert countries["CMR"].country_name == "Cameroon"
    assert countries["CMR"].who_region == "AFR"
    # Non-sovereign territories excluded by default
    assert "MYT" not in countries
    assert "REU" not in countries
    assert "SHN" not in countries

    all_countries = load_country_reference(COUNTRY_CSV_PATH, include_non_sovereign=True)
    assert "MYT" in all_countries


def test_load_panel_mapping_validation_errors(tmp_path: Path) -> None:
    # Duplicate target_column
    bad = {
        "target_table": "silver.panel_country_year",
        "sources": [
            {"source_id": "s1", "format": "csv", "target_column": "cases_estimated"},
            {"source_id": "s2", "format": "csv", "target_column": "cases_estimated"},
        ],
    }
    p = tmp_path / "dup_target.json"
    p.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate target_column"):
        load_panel_mapping(p)

    # Unsupported target_column
    bad_col = {
        "target_table": "silver.panel_country_year",
        "sources": [{"source_id": "s1", "format": "csv", "target_column": "unknown_metric"}],
    }
    p2 = tmp_path / "bad_col.json"
    p2.write_text(json.dumps(bad_col), encoding="utf-8")
    with pytest.raises(ValueError, match="invalid column"):
        load_panel_mapping(p2)


def test_numeric_and_year_parsing_never_coerces_missing_to_zero() -> None:
    assert parse_numeric_value(None) is None
    assert parse_numeric_value("") is None
    assert parse_numeric_value("   ") is None
    assert parse_numeric_value("NaN") is None
    assert parse_numeric_value(float("nan")) is None
    # Real zero stays 0.0
    assert parse_numeric_value(0) == 0.0
    assert parse_numeric_value("0.0") == 0.0
    # Unit conversion
    assert parse_numeric_value(10.0, scale=100.0, offset=-5.0) == 995.0

    with pytest.raises(ValueError, match="Boolean"):
        parse_numeric_value(True)

    assert parse_year(2024) == 2024
    assert parse_year("2024") == 2024
    assert parse_year(2024.0) == 2024
    assert parse_year(None) is None
    with pytest.raises(ValueError, match="non-integer"):
        parse_year(2024.5)


def test_normalize_iso3_and_record_filters() -> None:
    assert normalize_iso3(" cmr ") == "CMR"
    assert normalize_iso3("CM") is None
    assert normalize_iso3("123") is None
    assert normalize_iso3(None) is None

    rec = {"SpatialDimType": "COUNTRY", "TimeDimType": "YEAR", "Dim1": None}
    assert record_matches_filters(rec, {"SpatialDimType": "COUNTRY", "Dim1": None}) is True
    assert record_matches_filters({**rec, "Dim1": "SEX_MLE"}, {"Dim1": None}) is False


def test_validate_panel_rows_accepts_sample_and_catches_violations() -> None:
    sample = json.loads(SAMPLE_PANEL_PATH.read_text(encoding="utf-8"))
    warnings = validate_panel_rows(sample["rows"], expected_run_id="sample_20261211T120000")
    assert warnings == []

    # Non-blocking warning when cases_reported > cases_estimated
    warn_row = dict(sample["rows"][0], cases_estimated=50000.0, cases_reported=98000)
    warnings = validate_panel_rows([warn_row])
    assert len(warnings) == 1
    assert "cases_reported" in warnings[0]

    # Duplicate PK fails
    with pytest.raises(ValueError, match="duplicate primary key"):
        validate_panel_rows([sample["rows"][0], sample["rows"][0]])

    # Negative count fails
    neg_row = dict(sample["rows"][0], cases_estimated=-1.0)
    with pytest.raises(ValueError, match="must be >= 0"):
        validate_panel_rows([neg_row])

    # Percentage out of [0, 100] fails
    pct_row = dict(sample["rows"][0], itn_coverage_pct=105.0)
    with pytest.raises(ValueError, match=r"\[0, 100\]"):
        validate_panel_rows([pct_row])

    # Lowercase iso3 fails
    bad_iso = dict(sample["rows"][0], iso3="cmr")
    with pytest.raises(ValueError, match="invalid iso3"):
        validate_panel_rows([bad_iso])


def test_staging_table_name_allowlist() -> None:
    from spark_jobs.silver_contract import make_staging_table_name

    name1 = make_staging_table_name("silver.panel_country_year")
    name2 = make_staging_table_name("silver.panel_country_year")
    assert name1.startswith("silver._stg_panel_country_year_")
    assert name1 != name2
    with pytest.raises(ValueError, match="Unsupported target table"):
        make_staging_table_name("public.evil; DROP TABLE ops.runs")


def _write_who_bronze(
    bronze_root: Path,
    source_id: str,
    run_id: str,
    records: list[dict],
) -> Path:
    run_dir = bronze_root / source_id / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    # Write data page + manifest.json (which clean_join must skip)
    (run_dir / f"{source_id}_p0001.json").write_text(
        json.dumps({"@odata.context": "test", "value": records}),
        encoding="utf-8",
    )
    (run_dir / "manifest.json").write_text(
        json.dumps({"source_id": source_id, "run_id": run_id, "files": []}),
        encoding="utf-8",
    )
    return run_dir


def test_spark_clean_join_who_end_to_end_and_replay(tmp_path: Path) -> None:
    pyspark = pytest.importorskip("pyspark")
    _ = pyspark
    from spark_jobs.clean_join import (
        build_spark_session,
        resolve_bronze_source_paths,
        run_clean_join_job,
    )

    run_id = "20261230T120000Z-test14"
    bronze_root = tmp_path / "bronze"
    silver_out = tmp_path / "silver" / "panel_country_year"

    # WHO MALARIA_EST_CASES: 2014 & 2015 for CMR, plus MYT (non-sovereign) & disaggregated Dim1 row
    _write_who_bronze(
        bronze_root,
        "who_malaria_est_cases",
        run_id,
        [
            {
                "SpatialDim": "cmr",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2014,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 6500123.45,
            },
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 7100000.0,
            },
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": "SEX_MLE",
                "NumericValue": 3500000.0,
            },
            {
                "SpatialDim": "MYT",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 10.0,
            },
        ],
    )

    # WHO MALARIA_CONF_CASES: 2014 intentionally missing (must stay NULL, never 0), 2015 present
    _write_who_bronze(
        bronze_root,
        "who_malaria_conf_cases",
        run_id,
        [
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 1200000.0,
            },
        ],
    )

    # WHO MALARIA_EST_INCIDENCE & MALARIA_ITN_COVERAGE
    _write_who_bronze(
        bronze_root,
        "who_malaria_est_incidence",
        run_id,
        [
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2014,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 290.125,
            },
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 305.5,
            },
        ],
    )
    _write_who_bronze(
        bronze_root,
        "who_malaria_itn_coverage",
        run_id,
        [
            {
                "SpatialDim": "CMR",
                "SpatialDimType": "COUNTRY",
                "TimeDim": 2015,
                "TimeDimType": "YEAR",
                "Dim1": None,
                "NumericValue": 64.25,
            },
        ],
    )

    mapping_cfg = load_panel_mapping(DEFAULT_MAPPING_PATH)
    source_paths = resolve_bronze_source_paths(
        mapping_cfg,
        bronze_root=str(bronze_root),
        run_id=run_id,
        explicit_sources={},
    )
    assert set(source_paths) == {
        "who_malaria_est_cases",
        "who_malaria_conf_cases",
        "who_malaria_est_incidence",
        "who_malaria_itn_coverage",
    }

    spark = build_spark_session("t14-unit-test", master="local[2]")
    try:
        summary1 = run_clean_join_job(
            spark,
            mapping_config=mapping_cfg,
            source_paths=source_paths,
            output_uri=str(silver_out),
            run_id=run_id,
            country_ref_path=str(COUNTRY_CSV_PATH),
        )
        assert summary1["row_count"] == 2
        assert summary1["warnings"] == []

        # Replay the exact same run_id: must overwrite idempotently with same 2 rows
        summary2 = run_clean_join_job(
            spark,
            mapping_config=mapping_cfg,
            source_paths=source_paths,
            output_uri=str(silver_out),
            run_id=run_id,
            country_ref_path=str(COUNTRY_CSV_PATH),
        )
        assert summary2["row_count"] == 2

        df = spark.read.parquet(summary2["output_parquet"])
        assert tuple(df.columns) == PANEL_COLUMNS
        rows = {r["year"]: r.asDict() for r in df.collect()}
        assert set(rows) == {2014, 2015}

        # 2014: cases_reported and itn_coverage_pct must be None (NULL, never 0)
        assert rows[2014]["run_id"] == run_id
        assert rows[2014]["iso3"] == "CMR"
        assert rows[2014]["country_name"] == "Cameroon"
        assert rows[2014]["who_region"] == "AFR"
        assert rows[2014]["cases_estimated"] == Decimal("6500123.4500")
        assert rows[2014]["cases_reported"] is None
        assert rows[2014]["incidence_per_1000_at_risk"] == Decimal("290.1250")
        assert rows[2014]["itn_coverage_pct"] is None
        assert rows[2014]["rain_mm_mean"] is None

        # 2015: all four WHO metrics populated
        assert rows[2015]["cases_reported"] == 1200000
        assert rows[2015]["itn_coverage_pct"] == Decimal("64.2500")
    finally:
        spark.stop()
