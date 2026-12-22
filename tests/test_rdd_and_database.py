"""Automated tests for Spark RDD analytics and persistent 'energypulse' database."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys

import pytest

from src.data_ingestion.utils import load_json
from src.spark_processing.config import SparkProcessingConfig, get_spark_config
from src.spark_processing.database import (
    DATABASE_NAME,
    query_energypulse_database,
    register_energypulse_database,
)
from src.spark_processing.rdd_analytics import run_rdd_consumption_analysis
from src.spark_processing.spark_session import (
    create_spark_session,
    stop_spark_session,
)


def _sandbox_cfg(tmp_path: Path) -> SparkProcessingConfig:
    """Build an isolated SparkProcessingConfig for database and RDD tests."""
    processed = tmp_path / "processed"
    reports = tmp_path / "reports"
    processed.mkdir(parents=True, exist_ok=True)
    reports.mkdir(parents=True, exist_ok=True)
    base = get_spark_config()
    return SparkProcessingConfig(
        project_root=base.project_root,
        processed_dir=processed,
        metadata_dir=base.metadata_dir,
        parquet_consumption_dir=processed / "consumption_parquet",
        parquet_tariffs_dir=processed / "tariffs_2013_parquet",
        parquet_tou_2013_enriched_dir=processed / "consumption_2013_tou_enriched_parquet",
        spark_local_dir=tmp_path / "spark_local",
        spark_warehouse_dir=processed / "spark_warehouse",
        metastore_db_dir=processed / "spark_metastore_db",
        phase2_reports_dir=reports,
        phase2_figures_dir=reports / "figures",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions=4,
    )


def test_rdd_transformations_and_actions_on_synthetic_data(tmp_path: Path) -> None:
    """Verify map, filter, flatMap, reduceByKey, mapValues, count, take, collect."""
    cfg = _sandbox_cfg(tmp_path)
    spark = create_spark_session(
        config=cfg,
        app_name="EnergyPulse-RDD-Unit-Test",
        enable_hive=False,
    )
    try:
        df = spark.createDataFrame(
            [
                ("MAC000001", "Std", "2013-01-01 00:00:00", 0.5, 2013, 1),
                ("MAC000001", "Std", "2013-01-01 00:30:00", 0.0, 2013, 1),
                ("MAC000001", "Std", "2013-01-01 01:00:00", None, 2013, 1),
                ("MAC000002", "ToU", "2013-01-01 00:00:00", 1.5, 2013, 1),
                ("MAC000099", "ToU", "2013-01-01 00:00:00", 9.9, 2013, 1),  # excluded by max_meter_id
            ],
            ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"],
        ).selectExpr(
            "lcl_id",
            "tariff_type",
            "to_timestamp(measured_at) as measured_at",
            "cast(kwh_hh as double) as kwh_hh",
            "cast(year as int) as year",
            "cast(month as int) as month",
        )

        res = run_rdd_consumption_analysis(
            df,
            year=2013,
            month=1,
            max_meter_id="MAC000030",
        )

        assert res["raw_rdd_count"] == 4
        assert res["valid_rdd_count"] == 3
        assert res["zero_rdd_count"] == 1
        assert res["tagged_flatmap_count"] == 6
        assert res["distinct_meter_count"] == 2
        assert len(res["mapped_take_5"]) == 4
        assert len(res["tagged_take_5"]) == 5

        by_meter = {row["lcl_id"]: row for row in res["meter_summary"]}
        assert by_meter["MAC000001"]["total_kwh"] == 0.5
        assert by_meter["MAC000001"]["measurement_count"] == 2
        assert by_meter["MAC000001"]["mean_kwh"] == 0.25
        assert by_meter["MAC000002"]["total_kwh"] == 1.5
    finally:
        stop_spark_session(spark, cleanup_local_dir=True, config=cfg)


def test_persistent_database_registration_and_cross_session_discovery(tmp_path: Path) -> None:
    """Verify energypulse database and external Parquet tables persist across Spark sessions."""
    cfg = _sandbox_cfg(tmp_path)

    # Create tiny synthetic Parquet datasets matching Phase 2 schemas
    spark_prep = create_spark_session(config=cfg, app_name="PrepParquet", enable_hive=False)
    try:
        cons_df = spark_prep.createDataFrame(
            [
                ("MAC000001", "Std", "2013-01-01 00:00:00", 0.4, 2013, 1),
                ("MAC000002", "ToU", "2013-01-01 00:30:00", 0.8, 2013, 1),
            ],
            ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"],
        ).selectExpr(
            "lcl_id",
            "tariff_type",
            "to_timestamp(measured_at) as measured_at",
            "cast(kwh_hh as double) as kwh_hh",
            "cast(year as int) as year",
            "cast(month as int) as month",
        )
        cons_df.write.mode("overwrite").partitionBy("year", "month").parquet(
            str(cfg.parquet_consumption_dir)
        )

        tariffs_df = spark_prep.createDataFrame(
            [("2013-01-01 00:30:00", "High")],
            ["tariff_datetime", "tariff_period"],
        ).selectExpr("to_timestamp(tariff_datetime) as tariff_datetime", "tariff_period")
        tariffs_df.write.mode("overwrite").parquet(str(cfg.parquet_tariffs_dir))

        tou_df = spark_prep.createDataFrame(
            [("MAC000002", "ToU", "2013-01-01 00:30:00", 0.8, "High", 2013, 1)],
            ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "tariff_period", "year", "month"],
        ).selectExpr(
            "lcl_id",
            "tariff_type",
            "to_timestamp(measured_at) as measured_at",
            "cast(kwh_hh as double) as kwh_hh",
            "tariff_period",
            "cast(year as int) as year",
            "cast(month as int) as month",
        )
        tou_df.write.mode("overwrite").partitionBy("month").parquet(
            str(cfg.parquet_tou_2013_enriched_dir)
        )
    finally:
        stop_spark_session(spark_prep, cleanup_local_dir=True, config=cfg)

    # Verify across two separate subprocesses (real JVM restart + Derby persistence)
    script = f"""
from pathlib import Path
from src.spark_processing.config import SparkProcessingConfig, get_spark_config
from src.spark_processing.database import register_energypulse_database, query_energypulse_database
from src.spark_processing.spark_session import create_spark_session, stop_spark_session

base = get_spark_config()
processed = Path({str(cfg.processed_dir)!r})
cfg = SparkProcessingConfig(
    project_root=base.project_root,
    processed_dir=processed,
    metadata_dir=base.metadata_dir,
    parquet_consumption_dir=processed / "consumption_parquet",
    parquet_tariffs_dir=processed / "tariffs_2013_parquet",
    parquet_tou_2013_enriched_dir=processed / "consumption_2013_tou_enriched_parquet",
    spark_local_dir=Path({str(cfg.spark_local_dir)!r}),
    spark_warehouse_dir=processed / "spark_warehouse",
    metastore_db_dir=processed / "spark_metastore_db",
    master="local[2]",
    driver_memory="1g",
    shuffle_partitions=4,
)
s1 = create_spark_session(config=cfg, app_name="DBSession1", enable_hive=True)
reg = register_energypulse_database(s1, config=cfg)
assert reg["database"] == "energypulse"
stop_spark_session(s1, cleanup_local_dir=True, config=cfg)

s2 = create_spark_session(config=cfg, app_name="DBSession2", enable_hive=True)
ver = query_energypulse_database(s2)
assert "energypulse" in ver["databases"]
assert ver["consumption_summary"]["total_records"] == 2
assert ver["tariffs_2013_summary"][0]["interval_count"] == 1
assert ver["consumption_tou_2013_summary"][0]["record_count"] == 1
stop_spark_session(s2, cleanup_local_dir=True, config=cfg)
print("CROSS_SESSION_OK")
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(cfg.project_root),
        capture_output=True,
        text=True,
        check=True,
    )
    assert "CROSS_SESSION_OK" in proc.stdout


def test_real_energypulse_database_manifest_and_rdd_slice_if_present() -> None:
    """Validate real Phase 2 persistent database manifest and run RDD slice if Parquet exists."""
    cfg = get_spark_config()
    db_manifest_path = cfg.metadata_dir / "spark_database_manifest.json"
    if not db_manifest_path.exists() or not cfg.parquet_consumption_dir.exists():
        pytest.skip("Real Phase 2 Parquet / database manifest not present.")

    manifest = load_json(db_manifest_path)
    assert manifest["registration"]["database"] == DATABASE_NAME
    assert set(manifest["registration"]["tables"]) == {
        "consumption",
        "consumption_tou_2013",
        "tariffs_2013",
    }
    assert manifest["cross_session_verification"]["consumption_summary"]["total_records"] == 167_817_021
    assert (cfg.phase2_reports_dir / "spark_database_report.md").exists()

    spark = create_spark_session(
        config=cfg,
        app_name="EnergyPulse-Real-RDD-Check",
        driver_memory="1g",
        shuffle_partitions=8,
        enable_hive=False,
    )
    try:
        df = spark.read.parquet(str(cfg.parquet_consumption_dir))
        rdd_res = run_rdd_consumption_analysis(
            df,
            year=2013,
            month=1,
            max_meter_id="MAC000010",
        )
        assert rdd_res["raw_rdd_count"] > 0
        assert rdd_res["distinct_meter_count"] > 0
        assert rdd_res["tagged_flatmap_count"] == 2 * rdd_res["valid_rdd_count"]
    finally:
        stop_spark_session(spark, cleanup_local_dir=True, config=cfg)
