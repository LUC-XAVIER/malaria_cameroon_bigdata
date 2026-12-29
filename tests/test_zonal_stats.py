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
    height, width = data.shape
    transform = from_origin(origin_x, origin_y, pixel_size, pixel_size)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=1,
        dtype=str(data.dtype),
        crs=crs,
        transform=transform,
        nodata=nodata,
    ) as dst:
        dst.write(data, 1)
    return path


def _write_test_boundaries(path: Path, features: list[dict]) -> Path:
    payload = {"type": "FeatureCollection", "features": features}
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _box_feature(iso3: str, minx: float, miny: float, maxx: float, maxy: float, name: str = "") -> dict:
    return {
        "type": "Feature",
        "properties": {"shapeGroup": iso3, "shapeName": name or iso3},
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


def test_extract_year_from_uri_patterns() -> None:
    assert extract_year_from_uri("/data/cmr_pop_2024_CN_1km_R2025A_UA_v1.tif") == 2024
    assert extract_year_from_uri("s3a://malaria-lake/bronze/chirps/chirps-v3.0.2019.tif") == 2019
    assert extract_year_from_uri("CHIRTSmax.2016.12.tif") == 2016
    with pytest.raises(ValueError, match="Could not extract year"):
        extract_year_from_uri("/data/no_year_here.tif")


def test_load_boundaries_normalizes_iso3_and_filters(tmp_path: Path) -> None:
    gj = _write_test_boundaries(
        tmp_path / "countries.geojson",
        [
            _box_feature("cmr", 10.0, 6.0, 12.0, 10.0, "Cameroon"),
            _box_feature("nga", 12.0, 6.0, 14.0, 10.0, "Nigeria"),
        ],
    )
    all_b = load_boundaries(str(gj))
    assert [b["iso3"] for b in all_b] == ["CMR", "NGA"]

    filtered = load_boundaries(str(gj), iso3_allowlist=load_iso3_allowlist("cmr"))
    assert [b["iso3"] for b in filtered] == ["CMR"]


def test_compute_zonal_stats_exact_and_nodata_override(tmp_path: Path) -> None:
    # 4x4 grid covering x=[10, 14], y=[6, 10] (each pixel 1x1 deg)
    # Left half x=[10, 12] -> CMR; Right half x=[12, 14] -> NGA
    # Include CHIRPS-style -9999.0 pixels with nodata=None in header to verify override!
    grid = np.array(
        [
            [100.0, 200.0, -9999.0, 50.0],
            [300.0, -9999.0, 150.0, 250.0],
            [400.0, 500.0, -5.0, 350.0],
            [-9999.0, 600.0, -9999.0, -9999.0],
        ],
        dtype=np.float32,
    )
    raster_path = _write_test_geotiff(tmp_path / "chirps-v3.0.2024.tif", grid, nodata=None)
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
        file_id=make_file_id("chirps_v3", 2024, str(raster_path)),
        uri=str(raster_path),
        source_id="chirps_v3",
        metric="rain_mm_mean",
        unit="mm",
        year=2024,
        nodata=-9999.0,
        min_valid=0.0,
    )
    rows = compute_zonal_stats_for_raster(task, boundaries, run_id="run-test-01")
    by_iso = {r["iso3"]: r for r in rows}

    # CMR valid pixels: 100, 200, 300, 400, 500, 600 -> count=6, sum=2100, mean=350
    cmr = by_iso["CMR"]
    assert cmr["run_id"] == "run-test-01"
    assert cmr["year"] == 2024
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


def test_per_file_checkpoint_and_partial_resume(tmp_path: Path) -> None:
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


def test_load_tasks_from_manifest(tmp_path: Path) -> None:
    raster_dir = tmp_path / "tifs"
    raster_dir.mkdir()
    _write_test_geotiff(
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


def test_checkpoint_store_s3_key_no_double_slash() -> None:
    store = CheckpointStore("s3a://malaria-lake/silver/run_id=r1/_checkpoints/")
    assert store._s3_key() == "silver/run_id=r1/_checkpoints"
    assert store._s3_key("file1", "data.parquet") == "silver/run_id=r1/_checkpoints/file1/data.parquet"
    assert "//" not in store.data_parquet_uri("file1").replace("s3a://", "")


def test_spark_job_end_to_end_with_partial_resume_and_force(tmp_path: Path) -> None:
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
    boundaries = load_boundaries(
        str(
            _write_test_boundaries(
                tmp_path / "cmr.geojson",
                [_box_feature("CMR", 10.0, 8.0, 12.0, 10.0)],
            )
        )
    )
    t2023 = discover_raster_tasks([str(r2023)], source_id="worldpop", metric="population", unit="persons")
    t_all = discover_raster_tasks(
        [str(r2023), str(r2024)], source_id="worldpop", metric="population", unit="persons"
    )

    out_dir = str(tmp_path / "out")
    spark = build_spark_session("test-t13-zonal-stats", master="local[2]")
    try:
        # 1. Partial run (only 2023)
        s1 = run_zonal_stats_job(
            spark,
            tasks=t2023,
            boundaries=boundaries,
            output_uri=out_dir,
            run_id="run-spark-1",
            partitions=2,
        )
        assert s1["processed_files"] == 1
        assert s1["skipped_files"] == 0
        assert s1["total_rows"] == 1

        # 2. Resume with both 2023 & 2024 -> 2023 skipped, 2024 processed
        s2 = run_zonal_stats_job(
            spark,
            tasks=t_all,
            boundaries=boundaries,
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

        # 3. Force recomputation -> 0 skipped, 2 processed
        s3 = run_zonal_stats_job(
            spark,
            tasks=t_all,
            boundaries=boundaries,
            output_uri=out_dir,
            run_id="run-spark-2",
            force=True,
            partitions=2,
        )
        assert s3["skipped_files"] == 0
        assert s3["processed_files"] == 2
        assert s3["total_rows"] == 2
    finally:
        spark.stop()
