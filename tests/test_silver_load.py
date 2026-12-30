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

    by_id = {s.source_id: s for s in cfg.sources}
    for zonal_id in ("zonal_rain_annual", "zonal_temp_annual", "zonal_population_annual"):
        assert "month" in by_id[zonal_id].filters
        assert by_id[zonal_id].filters["month"] is None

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


def test_country_reference_cwd_independent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    countries = load_country_reference("mappings/country_iso3.csv")
    assert "CMR" in countries
    assert countries["CMR"].country_name == "Cameroon"
    cfg = load_panel_mapping("mappings/silver_panel_mapping.json")
    assert cfg.target_table == "silver.panel_country_year"


def test_s3_utils_gdal_free_uri_parsing() -> None:
    from spark_jobs.s3_utils import parse_s3_uri, to_spark_s3a_uri

    assert parse_s3_uri("s3://malaria-lake/bronze/who/r1") == ("malaria-lake", "bronze/who/r1")
    assert parse_s3_uri("s3a://malaria-lake/silver/r1") == ("malaria-lake", "silver/r1")
    assert parse_s3_uri("/local/path") is None
    assert to_spark_s3a_uri("s3://malaria-lake/a/b") == "s3a://malaria-lake/a/b"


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
    spark = build_spark_session("t14-unit-test", master="local[2]")
    try:
        # Also seed a zonal_rain_annual Parquet Bronze dir with a monthly row (month=6)
        # that must be filtered out and a manifest.json that pathGlobFilter must ignore.
        zonal_dir = bronze_root / "zonal_rain_annual" / run_id
        zonal_dir.mkdir(parents=True, exist_ok=True)
        zonal_df = spark.createDataFrame(
            [
                ("CMR", 2015, None, "rain_mm_mean", 1450.25),
                ("CMR", 2015, 6, "rain_mm_mean", 999.0),
            ],
            ["iso3", "year", "month", "metric", "stat_mean"],
        )
        zonal_df.write.mode("overwrite").parquet(str(zonal_dir))
        (zonal_dir / "manifest.json").write_text(
            json.dumps({"source_id": "zonal_rain_annual", "run_id": run_id, "files": []}),
            encoding="utf-8",
        )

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
            "zonal_rain_annual",
        }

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

        # 2014: cases_reported, itn_coverage_pct, rain_mm_mean must be None (NULL, never 0)
        assert rows[2014]["run_id"] == run_id
        assert rows[2014]["iso3"] == "CMR"
        assert rows[2014]["country_name"] == "Cameroon"
        assert rows[2014]["who_region"] == "AFR"
        assert rows[2014]["cases_estimated"] == Decimal("6500123.4500")
        assert rows[2014]["cases_reported"] is None
        assert rows[2014]["incidence_per_1000_at_risk"] == Decimal("290.1250")
        assert rows[2014]["itn_coverage_pct"] is None
        assert rows[2014]["rain_mm_mean"] is None

        # 2015: all four WHO metrics + annual zonal rain (monthly row excluded)
        assert rows[2015]["cases_reported"] == 1200000
        assert rows[2015]["itn_coverage_pct"] == Decimal("64.2500")
        assert rows[2015]["rain_mm_mean"] == Decimal("1450.2500")

        # Non-ANSI guard 1: unparseable non-blank numeric string must fail explicitly
        bad_str_root = tmp_path / "bronze_bad_str"
        _write_who_bronze(
            bad_str_root,
            "who_malaria_est_cases",
            run_id,
            [
                {
                    "SpatialDim": "CMR",
                    "SpatialDimType": "COUNTRY",
                    "TimeDim": 2015,
                    "TimeDimType": "YEAR",
                    "Dim1": None,
                    "NumericValue": "5 688 798",
                }
            ],
        )
        with pytest.raises(ValueError, match="unparseable or infinite"):
            run_clean_join_job(
                spark,
                mapping_config=mapping_cfg,
                source_paths={"who_malaria_est_cases": str(bad_str_root / "who_malaria_est_cases" / run_id)},
                output_uri=str(tmp_path / "silver_bad_str"),
                run_id=run_id,
                country_ref_path=str(COUNTRY_CSV_PATH),
            )

        # Non-ANSI guard 2: extreme percentage >= 1000.0 must fail pre-cast instead of overflowing Decimal(7,4) to NULL
        bad_ovf_root = tmp_path / "bronze_bad_ovf"
        _write_who_bronze(
            bad_ovf_root,
            "who_malaria_itn_coverage",
            run_id,
            [
                {
                    "SpatialDim": "CMR",
                    "SpatialDimType": "COUNTRY",
                    "TimeDim": 2015,
                    "TimeDimType": "YEAR",
                    "Dim1": None,
                    "NumericValue": 1200.0,
                }
            ],
        )
        with pytest.raises(ValueError, match="pre-cast validation failed"):
            run_clean_join_job(
                spark,
                mapping_config=mapping_cfg,
                source_paths={"who_malaria_itn_coverage": str(bad_ovf_root / "who_malaria_itn_coverage" / run_id)},
                output_uri=str(tmp_path / "silver_bad_ovf"),
                run_id=run_id,
                country_ref_path=str(COUNTRY_CSV_PATH),
            )
    finally:
        spark.stop()


def test_load_postgres_mocked_swap_cleanup_and_run_id_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyspark")
    pytest.importorskip("psycopg2")
    from unittest.mock import MagicMock

    from pyspark.sql import DataFrame

    from spark_jobs import load_postgres
    from spark_jobs.clean_join import SILVER_PANEL_SCHEMA, build_spark_session

    run_id = "20261230T160000Z-mockpg"
    parquet_dir = tmp_path / "silver" / run_id
    pg_cfg = {"host": "postgres", "port": 5432, "dbname": "platform", "user": "u", "password": "p"}

    spark = build_spark_session("t14-load-pg-unit-test", master="local[1]")
    try:
        valid_rows = [
            (
                run_id, "CMR", "Cameroon", "AFR", 2024,
                Decimal("7000000.0000"), 3000000, Decimal("250.0000"),
                None, None, None, None, None, None, Decimal("65.0000"),
            )
        ]
        spark.createDataFrame(valid_rows, schema=SILVER_PANEL_SCHEMA).write.mode("overwrite").parquet(str(parquet_dir))

        # _resolve_single_run_id rejects mismatched and multi-run datasets
        single_df = spark.read.parquet(str(parquet_dir))
        assert load_postgres._resolve_single_run_id(single_df, run_id) == run_id
        with pytest.raises(ValueError, match="does not match --run-id"):
            load_postgres._resolve_single_run_id(single_df, "other-run")

        multi_df = spark.createDataFrame(
            valid_rows + [(
                "other-run", "CMR", "Cameroon", "AFR", 2024,
                Decimal("7000000.0000"), 3000000, Decimal("250.0000"),
                None, None, None, None, None, None, Decimal("65.0000"),
            )],
            schema=SILVER_PANEL_SCHEMA,
        )
        with pytest.raises(ValueError, match="multiple run_id values"):
            load_postgres._resolve_single_run_id(multi_df, None)

        # Fake psycopg2 connection tracking SQL statements & close() calls
        executed_sql: list[str] = []
        created_conns: list[object] = []

        class _FakeCursor:
            def __init__(self, run_exists: bool) -> None:
                self._run_exists = run_exists
                self.rowcount = 1
                self._last_sql = ""

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql: str, params=None) -> None:
                self._last_sql = sql.strip()
                executed_sql.append(self._last_sql)

            def fetchone(self):
                if self._last_sql.startswith("SELECT 1 FROM ops.runs"):
                    return (1,) if self._run_exists else None
                return (1,)

        class _FakeConn:
            def __init__(self, run_exists: bool) -> None:
                self._run_exists = run_exists
                self.closed = False

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def cursor(self):
                return _FakeCursor(self._run_exists)

            def close(self) -> None:
                self.closed = True

        # 1. Fail-fast when ensure_run_row=False and ops.runs row is missing
        monkeypatch.setattr(
            load_postgres.psycopg2,
            "connect",
            lambda **kw: _FakeConn(run_exists=False),
        )
        with pytest.raises(ValueError, match="not found in ops.runs"):
            load_postgres.load_parquet_to_postgres(
                spark, input_uri=str(parquet_dir), pg_config=pg_cfg, run_id=run_id, ensure_run_row=False
            )

        # 2. Normal path: CREATE TABLE -> JDBC save -> DELETE -> INSERT -> DROP TABLE, all conns closed
        executed_sql.clear()
        created_conns.clear()

        def _connect_ok(**kw):
            c = _FakeConn(run_exists=True)
            created_conns.append(c)
            return c

        monkeypatch.setattr(load_postgres.psycopg2, "connect", _connect_ok)
        fake_writer = MagicMock()
        fake_writer.format.return_value = fake_writer
        fake_writer.option.return_value = fake_writer
        fake_writer.mode.return_value = fake_writer
        monkeypatch.setattr(DataFrame, "write", property(lambda self: fake_writer))

        summary = load_postgres.load_parquet_to_postgres(
            spark, input_uri=str(parquet_dir), pg_config=pg_cfg, run_id=run_id, ensure_run_row=False
        )
        assert summary["rows_inserted"] == 1
        assert fake_writer.save.called
        assert all(c.closed for c in created_conns)
        create_idx = next(i for i, s in enumerate(executed_sql) if s.startswith("CREATE TABLE "))
        del_idx = next(i for i, s in enumerate(executed_sql) if s.startswith("DELETE FROM silver.panel_country_year"))
        ins_idx = next(i for i, s in enumerate(executed_sql) if s.startswith("INSERT INTO silver.panel_country_year"))
        drop_idx = next(i for i, s in enumerate(executed_sql) if s.startswith("DROP TABLE IF EXISTS "))
        assert create_idx < del_idx < ins_idx < drop_idx

        # 3. Failure during JDBC .save() still drops staging table in finally and closes all conns
        executed_sql.clear()
        created_conns.clear()
        fake_writer.save.side_effect = RuntimeError("simulated JDBC failure")
        with pytest.raises(RuntimeError, match="simulated JDBC failure"):
            load_postgres.load_parquet_to_postgres(
                spark, input_uri=str(parquet_dir), pg_config=pg_cfg, run_id=run_id, ensure_run_row=False
            )
        assert any(s.startswith("DROP TABLE IF EXISTS ") for s in executed_sql)
        assert all(c.closed for c in created_conns)
    finally:
        spark.stop()
