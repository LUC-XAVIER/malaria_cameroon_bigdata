"""Unit tests for T13 zonal_stats core computation, data contract, and per-file resume."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

np = pytest.importorskip("numpy")
rasterio = pytest.importorskip("rasterio")
from rasterio.transform import from_origin  # noqa: E402

from spark_jobs.zonal_stats_core import (  # noqa: E402
    CheckpointStore,
    RasterTask,
    compute_zonal_stats_for_raster,
    discover_raster_tasks,
    extract_year_from_uri,
    load_boundaries,
    load_iso3_allowlist,
    load_tasks_from_manifest,
    make_file_id,
    process_raster_task,
    to_spark_s3a_uri,
)


def _write_test_geotiff(
    path: Path,
    data: np.ndarray,
    *,
    nodata: float | None = None,
    origin_x: float = 10.0,
    origin_y: float = 10.0,
    pixel_size: float = 1.0,
    crs: str = "EPSG:4326",
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if data.ndim == 2:
        bands = data[np.newaxis, :, :]
    else:
        bands = data
    count, height, width = bands.shape
    transform = from_origin(origin_x, origin_y, pixel_size, pixel_size)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=count,
        dtype=str(bands.dtype),
        crs=crs,
        transform=transform,
        nodata=nodata,
    ) as dst:
        for idx in range(count):
            dst.write(bands[idx], idx + 1)
    return path


def _write_test_boundaries(path: Path, features: list[dict]) -> Path:
    payload = {"type": "FeatureCollection", "features": features}
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _box_feature(iso3: str | None, minx: float, miny: float, maxx: float, maxy: float, name: str = "") -> dict:
    return {
        "type": "Feature",
        "properties": {"shapeGroup": iso3, "shapeName": name or (iso3 or "")},
        "geometry": {
            "type": "Polygon",
            "coordinates": [
                [
                    [minx, miny],
                    [maxx, miny],
                    [maxx, maxy],
                    [minx, maxy],
                    [minx, miny],
                ]
            ],
        },
    }


def test_extract_year_from_uri_patterns_and_map_safety() -> None:
    assert extract_year_from_uri("/data/cmr_pop_2024_CN_1km_R2025A_UA_v1.tif") == 2024
    assert extract_year_from_uri("s3a://malaria-lake/bronze/chirps/chirps-v3.0.2019.tif") == 2019
    assert extract_year_from_uri("CHIRTSmax.2016.12.tif") == 2016
    # MAP naming convention: 6-digit release tag 202508 must NOT shadow 2022 data year
    assert extract_year_from_uri("Malaria__202508_Global_Pf_Parasite_Rate_CMR_2022.tif") == 2022
    assert extract_year_from_uri("Malaria__202608_Global_Pf_Incidence_Rate_CMR_2024.tif") == 2024
    # Ambiguous two standalone 4-digit years must fail explicitly instead of guessing
    with pytest.raises(ValueError, match="Ambiguous years"):
        extract_year_from_uri("Explorer__2020_Global_PfPR_CMR_2015.tif")
    with pytest.raises(ValueError, match="Could not extract year"):
        extract_year_from_uri("/data/no_year_here.tif")


def test_load_boundaries_allowlist_skips_disputed_features(tmp_path: Path) -> None:
    gj = _write_test_boundaries(
        tmp_path / "global.geojson",
        [
            _box_feature("cmr", 10.0, 6.0, 12.0, 10.0, "Cameroon"),
            _box_feature("-99", 0.0, 0.0, 1.0, 1.0, "Disputed"),
            _box_feature("", 2.0, 0.0, 3.0, 1.0, "Missing"),
            _box_feature("nga", 12.0, 6.0, 14.0, 10.0, "Nigeria"),
        ],
    )
    # Without allowlist, invalid ISO3 features are rejected
    with pytest.raises(ValueError, match="missing or invalid ISO3"):
        load_boundaries(str(gj))

    # With allowlist, unrelated disputed/empty features are skipped cleanly
    filtered = load_boundaries(str(gj), iso3_allowlist=load_iso3_allowlist("cmr,nga"))
    assert [b["iso3"] for b in filtered] == ["CMR", "NGA"]


def test_load_iso3_allowlist_csv_sovereign_and_missing_path(tmp_path: Path) -> None:
    csv_path = tmp_path / "country_iso3.csv"
    csv_path.write_text(
        "iso3,country_name,is_sovereign_state\n"
        "CMR,Cameroon,true\n"
        "NGA,Nigeria,true\n"
        "MYT,Mayotte,false\n",
        encoding="utf-8",
    )
    assert load_iso3_allowlist(str(csv_path)) == {"CMR", "NGA"}
    assert load_iso3_allowlist(str(csv_path), include_non_sovereign=True) == {"CMR", "NGA", "MYT"}

    with pytest.raises(FileNotFoundError, match="not found"):
        load_iso3_allowlist("mappings/does_not_exist.csv")

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("iso3\nCMR\nINVALID_CODE\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid ISO3 value"):
        load_iso3_allowlist(str(bad_csv))


def test_make_file_id_includes_computation_parameters() -> None:
    uri = "/data/chirps-v3.0.2024.tif"
    id_a = make_file_id("chirps", 2024, uri, metric="rain_mm_mean", unit="mm", nodata=-9999.0)
    id_b = make_file_id("chirps", 2024, uri, metric="rain_mm_max", unit="mm", nodata=-9999.0)
    id_c = make_file_id("chirps", 2024, uri, metric="rain_mm_mean", unit="mm", nodata=None)
    assert id_a != id_b
    assert id_a != id_c


def test_compute_zonal_stats_exact_nodata_multiband_and_iso3_scope(tmp_path: Path) -> None:
    # 4-band MAP-style GeoTIFF (band 1 = data, bands 2-4 = garbage to ensure indexes=[1] is used)
    band1 = np.array(
        [
            [100.0, 200.0, -9999.0, 50.0],
            [300.0, -9999.0, 150.0, 250.0],
            [400.0, 500.0, -5.0, 350.0],
            [-9999.0, 600.0, -9999.0, -9999.0],
        ],
        dtype=np.float32,
    )
    multi = np.stack([band1, np.full_like(band1, 9999.0), np.zeros_like(band1), np.ones_like(band1)])
    raster_path = _write_test_geotiff(tmp_path / "chirps-v3.0.2024.tif", multi, nodata=None)
    boundaries = load_boundaries(
        str(
            _write_test_boundaries(
                tmp_path / "adm0.geojson",
                [
                    _box_feature("CMR", 10.0, 6.0, 12.0, 10.0),
                    _box_feature("NGA", 12.0, 6.0, 14.0, 10.0),
                    _box_feature("GAB", 20.0, 0.0, 22.0, 2.0),  # outside raster extent
                ],
            )
        )
    )

    task = RasterTask(
        file_id=make_file_id("chirps_v3", 2024, str(raster_path), metric="rain_mm_mean", unit="mm", nodata=-9999.0, min_valid=0.0),
        uri=str(raster_path),
        source_id="chirps_v3",
        metric="rain_mm_mean",
        unit="mm",
        year=2024,
        month=7,
        nodata=-9999.0,
        min_valid=0.0,
    )
    rows = compute_zonal_stats_for_raster(task, boundaries, run_id="run-test-01")
    by_iso = {r["iso3"]: r for r in rows}

    # CMR valid pixels: 100, 200, 300, 400, 500, 600 -> count=6, sum=2100, mean=350
    cmr = by_iso["CMR"]
    assert cmr["run_id"] == "run-test-01"
    assert cmr["year"] == 2024
    assert cmr["month"] == 7
    assert cmr["unit"] == "mm"
    assert cmr["pixel_count"] == 6
    assert cmr["stat_sum"] == pytest.approx(2100.0)
    assert cmr["stat_mean"] == pytest.approx(350.0)
    assert cmr["stat_min"] == pytest.approx(100.0)
    assert cmr["stat_max"] == pytest.approx(600.0)
    assert cmr["nodata_used"] == pytest.approx(-9999.0)

    # NGA valid pixels (filtering -9999 and -5 < min_valid=0): 50, 150, 250, 350 -> count=4, mean=200
    nga = by_iso["NGA"]
    assert nga["pixel_count"] == 4
    assert nga["stat_sum"] == pytest.approx(800.0)
    assert nga["stat_mean"] == pytest.approx(200.0)

    # GAB outside raster extent -> pixel_count=0 and NULL stats (never 0 per data contract)
    gab = by_iso["GAB"]
    assert gab["pixel_count"] == 0
    assert gab["stat_sum"] is None
    assert gab["stat_mean"] is None
    assert gab["stat_min"] is None
    assert gab["stat_max"] is None

    # Country-scoped task (e.g., per-country WorldPop) emits only the target ISO3
    scoped_task = RasterTask(
        file_id=make_file_id("worldpop", 2024, str(raster_path), metric="population", unit="persons", iso3="CMR"),
        uri=str(raster_path),
        source_id="worldpop",
        metric="population",
        unit="persons",
        year=2024,
        iso3="cmr",
        nodata=-9999.0,
        min_valid=0.0,
    )
    scoped_rows = compute_zonal_stats_for_raster(scoped_task, boundaries, run_id="run-test-01")
    assert [r["iso3"] for r in scoped_rows] == ["CMR"]


def test_per_file_checkpoint_and_partial_resume(tmp_path: Path) -> None:
    _write_test_geotiff(
        tmp_path / "rasters" / "cmr_pop_2023.tif",
        np.array([[10.0, 20.0], [30.0, 40.0]], dtype=np.float32),
        nodata=-99999.0,
    )
    _write_test_geotiff(
        tmp_path / "rasters" / "cmr_pop_2024.tif",
        np.array([[15.0, 25.0], [35.0, 45.0]], dtype=np.float32),
        nodata=-99999.0,
    )
    boundaries = load_boundaries(
        str(_write_test_boundaries(tmp_path / "cmr.geojson", [_box_feature("CMR", 10.0, 8.0, 12.0, 10.0)]))
    )

    tasks = discover_raster_tasks(
        [str(tmp_path / "rasters")],
        source_id="worldpop",
        metric="population",
        unit="persons",
    )
    assert [t.year for t in tasks] == [2023, 2024]

    ckpt_dir = tmp_path / "checkpoints"
    store = CheckpointStore(str(ckpt_dir))

    # Partial run: process only 2023
    res_1 = process_raster_task(
        tasks[0], boundaries, run_id="run-resume-1", checkpoint_dir=str(ckpt_dir)
    )
    assert res_1["status"] == "processed"
    assert store.list_done_file_ids() == {tasks[0].file_id}

    # Simulated resume: only tasks not in list_done_file_ids() are pending
    done_before = store.list_done_file_ids()
    pending = [t for t in tasks if t.file_id not in done_before]
    assert [t.year for t in pending] == [2024]

    res_2 = process_raster_task(
        pending[0], boundaries, run_id="run-resume-1", checkpoint_dir=str(ckpt_dir)
    )
    assert res_2["status"] == "processed"
    assert store.list_done_file_ids() == {tasks[0].file_id, tasks[1].file_id}

    table = store.read_table([t.file_id for t in tasks])
    rows = sorted(table.to_pylist(), key=lambda r: r["year"])
    assert len(rows) == 2
    assert rows[0]["year"] == 2023 and rows[0]["stat_sum"] == pytest.approx(100.0)
    assert rows[1]["year"] == 2024 and rows[1]["stat_sum"] == pytest.approx(120.0)
    assert all(r["iso3"] == "CMR" and r["unit"] == "persons" for r in rows)


def test_load_tasks_from_manifest_and_year_validation(tmp_path: Path) -> None:
    raster_dir = tmp_path / "tifs"
    raster_dir.mkdir()
    tif = _write_test_geotiff(
        raster_dir / "chirps-v3.0.2022.tif",
        np.ones((2, 2), dtype=np.float32),
        nodata=-9999.0,
    )
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "rasters": [
                    {
                        "inputs": str(raster_dir),
                        "source_id": "chirps_v3",
                        "metric": "rain_mm_mean",
                        "unit": "mm",
                        "nodata": -9999.0,
                        "min_valid": 0.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    tasks = load_tasks_from_manifest(str(manifest))
    assert len(tasks) == 1
    assert tasks[0].year == 2022
    assert tasks[0].nodata == -9999.0
    assert tasks[0].min_valid == 0.0

    bad_manifest = tmp_path / "bad_year.json"
    bad_manifest.write_text(
        json.dumps(
            {
                "rasters": [
                    {
                        "uri": str(tif),
                        "source_id": "chirps_v3",
                        "metric": "rain_mm_mean",
                        "unit": "mm",
                        "year": 1800,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="out of expected range"):
        load_tasks_from_manifest(str(bad_manifest))


def test_checkpoint_store_s3_key_and_s3a_normalization() -> None:
    assert to_spark_s3a_uri("s3://malaria-lake/silver/out") == "s3a://malaria-lake/silver/out"
    assert to_spark_s3a_uri("s3a://malaria-lake/silver/out") == "s3a://malaria-lake/silver/out"

    store = CheckpointStore("s3://malaria-lake/silver/run_id=r1/_checkpoints/")
    assert store._s3_key() == "silver/run_id=r1/_checkpoints"
    assert store._s3_key("file1", "data.parquet") == "silver/run_id=r1/_checkpoints/file1/data.parquet"
    assert store.data_parquet_uri("file1") == "s3a://malaria-lake/silver/run_id=r1/_checkpoints/file1/data.parquet"
    assert "//" not in store.data_parquet_uri("file1").replace("s3a://", "")


def test_spark_job_end_to_end_resume_signature_and_duplicates(tmp_path: Path) -> None:
    pyspark = pytest.importorskip("pyspark")
    from spark_jobs.zonal_stats import build_spark_session, run_zonal_stats_job

    _ = pyspark
    r2023 = _write_test_geotiff(
        tmp_path / "rasters" / "cmr_pop_2023.tif",
        np.array([[10.0, 20.0], [30.0, 40.0]], dtype=np.float32),
        nodata=-99999.0,
    )
    r2024 = _write_test_geotiff(
        tmp_path / "rasters" / "cmr_pop_2024.tif",
        np.array([[15.0, 25.0], [35.0, 45.0]], dtype=np.float32),
        nodata=-99999.0,
    )
    gj_path = _write_test_boundaries(
        tmp_path / "countries.geojson",
        [
            _box_feature("CMR", 10.0, 8.0, 12.0, 10.0),
            _box_feature("NGA", 12.0, 8.0, 14.0, 10.0),
        ],
    )
    cmr_only = load_boundaries(str(gj_path), iso3_allowlist={"CMR"})
    both_countries = load_boundaries(str(gj_path), iso3_allowlist={"CMR", "NGA"})

    t2023 = discover_raster_tasks([str(r2023)], source_id="worldpop", metric="population", unit="persons")
    t_all = discover_raster_tasks(
        [str(r2023), str(r2024)], source_id="worldpop", metric="population", unit="persons"
    )

    out_dir = str(tmp_path / "out")
    spark = build_spark_session("test-t13-zonal-stats", master="local[2]")
    try:
        # 0. Duplicate file_ids rejected up front
        with pytest.raises(ValueError, match="Duplicate file_id"):
            run_zonal_stats_job(
                spark,
                tasks=[t2023[0], t2023[0]],
                boundaries=cmr_only,
                output_uri=out_dir,
                run_id="run-dup",
            )

        # 1. Partial run (only 2023, CMR only)
        s1 = run_zonal_stats_job(
            spark,
            tasks=t2023,
            boundaries=cmr_only,
            output_uri=out_dir,
            run_id="run-spark-1",
            partitions=2,
        )
        assert s1["processed_files"] == 1
        assert s1["skipped_files"] == 0
        assert s1["total_rows"] == 1

        # 2. Resume with both 2023 & 2024 (same CMR boundary) -> 2023 skipped, 2024 processed
        s2 = run_zonal_stats_job(
            spark,
            tasks=t_all,
            boundaries=cmr_only,
            output_uri=out_dir,
            run_id="run-spark-1",
            partitions=2,
        )
        assert s2["skipped_files"] == 1
        assert s2["processed_files"] == 1
        assert s2["total_rows"] == 2

        rows = spark.read.parquet(s2["output_parquet"]).orderBy("year").collect()
        assert [(r["iso3"], r["year"], r["unit"], r["run_id"]) for r in rows] == [
            ("CMR", 2023, "persons", "run-spark-1"),
            ("CMR", 2024, "persons", "run-spark-1"),
        ]
        assert rows[0]["stat_sum"] == pytest.approx(100.0)
        assert rows[1]["stat_sum"] == pytest.approx(120.0)

        # 3. Changing boundary ISO3 set invalidates stale checkpoint signatures -> recomputes both!
        s3 = run_zonal_stats_job(
            spark,
            tasks=t_all,
            boundaries=both_countries,
            output_uri=out_dir,
            run_id="run-spark-2",
            partitions=2,
        )
        assert s3["skipped_files"] == 0
        assert s3["processed_files"] == 2
        assert s3["total_rows"] == 4

        # 4. Force recomputation -> 0 skipped, 2 processed
        s4 = run_zonal_stats_job(
            spark,
            tasks=t_all,
            boundaries=both_countries,
            output_uri=out_dir,
            run_id="run-spark-3",
            force=True,
            partitions=2,
        )
        assert s4["skipped_files"] == 0
        assert s4["processed_files"] == 2
        assert s4["total_rows"] == 4
    finally:
        spark.stop()
