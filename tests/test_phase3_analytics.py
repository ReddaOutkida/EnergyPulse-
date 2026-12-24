"""Unit and integration tests for EnergyPulse Phase 3 modules and Streamlit dashboard."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import py_compile

import pytest

from src.data_ingestion.utils import load_json
from src.phase3_analytics.advanced_energy import (
    compute_2013_tariff_elasticity,
    compute_meter_profiles,
    compute_temporal_and_seasonal_analytics,
)
from src.phase3_analytics.anomaly_detection import (
    cluster_meter_load_profiles_mllib,
    detect_statistical_point_anomalies,
)
from src.phase3_analytics.config import Phase3Config, get_phase3_config
from src.phase3_analytics.forecasting import (
    build_hourly_forecast_dataset,
    train_and_evaluate_forecasters,
)
from src.phase3_analytics.graph_analytics import (
    build_and_analyze_meter_graph,
    create_graphframes_spark_session,
)
from src.phase3_analytics.streaming_sim import run_streaming_simulation
from src.spark_processing.spark_session import create_spark_session, stop_spark_session


def _make_phase3_sandbox(tmp_path: Path) -> Phase3Config:
    """Create an isolated Phase3Config inside tmp_path."""
    processed = tmp_path / "processed"
    p3 = processed / "phase3"
    reports = tmp_path / "reports" / "phase3"
    meta = tmp_path / "metadata" / "phase3"
    cfg = Phase3Config(
        project_root=tmp_path,
        processed_dir=processed,
        phase3_data_dir=p3,
        mllib_models_dir=p3 / "models",
        streaming_input_dir=p3 / "streaming_replay_input",
        streaming_checkpoint_dir=p3 / "streaming_checkpoint",
        streaming_output_dir=p3 / "streaming_output",
        spark_checkpoint_dir=p3 / "spark_checkpoints",
        metadata_dir=meta,
        reports_dir=reports,
        figures_dir=reports / "figures",
        screenshots_dir=reports / "screenshots",
        parquet_consumption_dir=processed / "consumption_parquet",
        parquet_tariffs_dir=processed / "tariffs_2013_parquet",
        parquet_tou_2013_enriched_dir=processed / "consumption_2013_tou_enriched_parquet",
        kmeans_k=2,
        forecast_split_date="2013-01-10 00:00:00",
        graph_max_meters=10,
        graph_similarity_threshold=0.90,
        graph_top_k_neighbors=3,
        streaming_high_alert_kwh=2.0,
    )
    cfg.ensure_directories()
    return cfg


@pytest.fixture(scope="module")
def spark_p3(tmp_path_factory: pytest.TempPathFactory):
    """Provide a shared GraphFrames-enabled local SparkSession for Phase 3 tests."""
    tmp_dir = tmp_path_factory.mktemp("phase3_spark")
    cfg = _make_phase3_sandbox(tmp_dir)
    spark = create_graphframes_spark_session(cfg, shuffle_partitions=4)
    try:
        yield spark
    finally:
        stop_spark_session(spark, cleanup_local_dir=True)


def _seed_synthetic_consumption(spark, cfg: Phase3Config) -> None:
    """Write 12 days of realistic half-hourly synthetic readings for 6 meters."""
    start = datetime(2013, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    rows = []
    meters = [
        ("MAC000001", "Std", 0.25),
        ("MAC000002", "Std", 0.30),
        ("MAC000003", "Std", 0.28),
        ("MAC000004", "ToU", 0.20),
        ("MAC000005", "ToU", 0.22),
        ("MAC000006", "ToU", 0.24),
    ]
    for step in range(12 * 48):
        dt = start + timedelta(minutes=30 * step)
        hour_factor = 1.6 if 17 <= dt.hour <= 20 else (0.6 if dt.hour <= 5 else 1.0)
        for idx, (mid, ttype, base_val) in enumerate(meters):
            val = round(base_val * hour_factor * (1.0 + 0.05 * idx), 4)
            if mid == "MAC000001" and step == 100:
                val = 8.5  # injected point anomaly
            if mid == "MAC000002" and step == 10:
                val = 0.0  # legitimate zero reading
            rows.append((mid, ttype, dt, val, dt.year, dt.month))

    cons_df = spark.createDataFrame(
        rows,
        ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"],
    )
    cons_df.write.mode("overwrite").partitionBy("year", "month").parquet(
        str(cfg.parquet_consumption_dir)
    )

    tariff_rows = []
    for step in range(12 * 48):
        dt = start + timedelta(minutes=30 * step)
        period = "High" if 17 <= dt.hour <= 20 else ("Low" if dt.hour <= 5 else "Normal")
        tariff_rows.append((dt, period))
    tar_df = spark.createDataFrame(tariff_rows, ["tariff_datetime", "tariff_period"])
    tar_df.write.mode("overwrite").parquet(str(cfg.parquet_tariffs_dir))


def test_phase3_advanced_energy_and_elasticity(spark_p3, tmp_path: Path) -> None:
    """Validate meter profiles, temporal aggregation, and 2013 ToU vs Std elasticity."""
    cfg = _make_phase3_sandbox(tmp_path)
    _seed_synthetic_consumption(spark_p3, cfg)

    cons_df = spark_p3.read.parquet(str(cfg.parquet_consumption_dir))
    tar_df = spark_p3.read.parquet(str(cfg.parquet_tariffs_dir))

    profiles_df, p_info = compute_meter_profiles(cons_df, config=cfg)
    assert p_info["meter_count"] == 6
    assert (cfg.phase3_data_dir / "meter_profiles.parquet").exists()
    assert profiles_df.filter("zero_kwh_count > 0").count() >= 1

    t_info = compute_temporal_and_seasonal_analytics(cons_df, config=cfg)
    assert t_info["daily_row_count"] == 24  # 12 days * 2 tariff types
    assert (cfg.reports_dir / "hourly_seasonal_profiles.csv").exists()

    e_info = compute_2013_tariff_elasticity(cons_df, tar_df, config=cfg)
    assert len(e_info["tou_vs_std_pct_deltas"]) == 3


def test_phase3_anomaly_detection_and_graphframes(spark_p3, tmp_path: Path) -> None:
    """Validate Z-score spike detection, MLlib KMeans clustering, and GraphFrames analytics."""
    cfg = _make_phase3_sandbox(tmp_path)
    _seed_synthetic_consumption(spark_p3, cfg)

    cons_df = spark_p3.read.parquet(str(cfg.parquet_consumption_dir))
    profiles_df, _ = compute_meter_profiles(cons_df, config=cfg)

    stat_res = detect_statistical_point_anomalies(cons_df, profiles_df, config=cfg)
    assert stat_res["total_flagged_events"] >= 1
    assert stat_res["top_10_alerts"][0]["lcl_id"] == "MAC000001"

    _, km_res = cluster_meter_load_profiles_mllib(cons_df, profiles_df, config=cfg)
    assert km_res["clustered_meter_count"] == 6
    assert -1.0 <= km_res["silhouette_score"] <= 1.0
    assert (cfg.mllib_models_dir / "kmeans_meter_profiles").exists()

    gf_res = build_and_analyze_meter_graph(spark_p3, config=cfg)
    assert gf_res["vertex_count"] == 6
    assert gf_res["directed_edge_count"] > 0
    assert gf_res["cross_tariff_std_tou_pairs"] > 0
    assert (cfg.phase3_data_dir / "graph_nodes.parquet").exists()


def test_phase3_forecasting_and_streaming(spark_p3, tmp_path: Path) -> None:
    """Validate chronological MLlib forecasting and Structured Streaming replay."""
    cfg = _make_phase3_sandbox(tmp_path)
    # Seed 14 days so lag_168h (7 days) + train + test (>= 2013-01-10) all have rows
    start = datetime(2013, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    rows = []
    for step in range(14 * 48):
        dt = start + timedelta(minutes=30 * step)
        hf = 1.5 if 17 <= dt.hour <= 20 else 0.9
        for i in range(100):
            mid = f"MAC{i + 1:06d}"
            ttype = "Std" if i < 50 else "ToU"
            val = 2.5 if (dt.date().isoformat() == "2013-01-05" and i == 0 and dt.hour == 18) else round(0.25 * hf, 4)
            rows.append((mid, ttype, dt, val, dt.year, dt.month))

    cons_df = spark_p3.createDataFrame(
        rows, ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"]
    )
    cons_df.write.mode("overwrite").partitionBy("year", "month").parquet(
        str(cfg.parquet_consumption_dir)
    )

    loaded = spark_p3.read.parquet(str(cfg.parquet_consumption_dir))
    featured = build_hourly_forecast_dataset(loaded, config=cfg)
    fc_res = train_and_evaluate_forecasters(featured, config=cfg)
    assert fc_res["train_rows"] > 0
    assert fc_res["test_rows"] > 0
    assert fc_res["best_model"] in {"RandomForestRegressor", "GBTRegressor"}
    assert (cfg.mllib_models_dir / "best_consumption_forecaster").exists()

    st_res = run_streaming_simulation(
        spark_p3, config=cfg, replay_date="2013-01-05", max_meters=20
    )
    assert st_res["batches_executed"] == 12
    assert st_res["total_events_processed"] == 20 * 48
    assert st_res["total_high_usage_alerts"] >= 2
    assert (cfg.streaming_output_dir / "windowed_aggregates.parquet").exists()


def test_real_phase3_outputs_and_streamlit_syntax() -> None:
    """Verify Streamlit app syntax and real Phase 3 pipeline manifest if executed."""
    app_path = get_phase3_config().project_root / "app" / "streamlit_app.py"
    assert app_path.exists()
    py_compile.compile(str(app_path), doraise=True)

    cfg = get_phase3_config()
    manifest_path = cfg.metadata_dir / "phase3_manifest.json"
    if not manifest_path.exists():
        pytest.skip("Full Phase 3 pipeline manifest not yet generated.")

    manifest = load_json(manifest_path)
    assert manifest["advanced_energy"]["meter_profiles_summary"]["meter_count"] == 5566
    assert manifest["forecasting"]["best_model"] in {"RandomForestRegressor", "GBTRegressor"}
    assert manifest["graph_analytics"]["vertex_count"] > 0
    assert manifest["streaming_simulation"]["total_events_processed"] > 0
    assert (cfg.reports_dir / "phase3_report.md").exists()
