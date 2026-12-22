"""Unit and integration tests for EnergyPulse Phase 2 Apache Spark modules."""

from __future__ import annotations

from pathlib import Path
import pytest

from src.data_ingestion.utils import load_json
from src.spark_processing.analytics import execute_spark_sql_queries, register_sql_views
from src.spark_processing.config import SparkProcessingConfig, get_spark_config
from src.spark_processing.ingestion import (
    compute_pre_dedup_quality_metrics,
    deduplicate_and_write_parquet,
    ingest_raw_consumption,
    standardize_and_validate_consumption,
)
from src.spark_processing.schemas import (
    build_curated_consumption_schema,
    build_raw_consumption_schema,
    build_tariffs_schema,
)
from src.spark_processing.spark_session import (
    create_spark_session,
    inspect_spark_environment,
    stop_spark_session,
)
from src.spark_processing.tariffs import enrich_2013_tou_with_tariffs


@pytest.fixture(scope="module")
def spark_session(tmp_path_factory: pytest.TempPathFactory):
    """Provide a single shared local SparkSession for all Phase 2 tests."""
    tmp_dir = tmp_path_factory.mktemp("spark_test_env")
    cfg = SparkProcessingConfig(
        processed_dir=tmp_dir / "processed",
        spark_local_dir=tmp_dir / "spark_local",
        phase2_reports_dir=tmp_dir / "reports",
        phase2_figures_dir=tmp_dir / "reports" / "figures",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions=4,
    )
    spark = create_spark_session(config=cfg, app_name="EnergyPulse-Phase2-Tests")
    try:
        yield spark
    finally:
        stop_spark_session(spark, cleanup_local_dir=True, config=cfg)


def _make_sandbox_config(tmp_path: Path) -> SparkProcessingConfig:
    """Create an isolated SparkProcessingConfig pointing at tmp_path outputs and real metadata."""
    base_cfg = get_spark_config()
    raw_cons = tmp_path / "data" / "raw" / "consumption"
    raw_tariffs = tmp_path / "data" / "raw" / "tariffs"
    processed = tmp_path / "data" / "processed"
    reports = tmp_path / "reports" / "spark_processing"
    raw_cons.mkdir(parents=True, exist_ok=True)
    raw_tariffs.mkdir(parents=True, exist_ok=True)
    processed.mkdir(parents=True, exist_ok=True)
    reports.mkdir(parents=True, exist_ok=True)

    return SparkProcessingConfig(
        project_root=base_cfg.project_root,
        raw_consumption_dir=raw_cons,
        raw_tariffs_dir=raw_tariffs,
        dataset_dir=base_cfg.dataset_dir,
        processed_dir=processed,
        metadata_dir=base_cfg.metadata_dir,
        parquet_consumption_dir=processed / "consumption_parquet",
        parquet_tariffs_dir=processed / "tariffs_2013_parquet",
        parquet_tou_2013_enriched_dir=processed / "consumption_2013_tou_enriched_parquet",
        quarantine_invalid_dir=processed / "quarantine" / "consumption_invalid",
        quarantine_conflicts_dir=processed / "quarantine" / "dedup_key_conflicts",
        spark_stage_dir=processed / "_tmp_dedup_stage",
        spark_local_dir=tmp_path / "spark_tmp",
        phase2_reports_dir=reports,
        phase2_figures_dir=reports / "figures",
        shuffle_partitions=4,
    )


def test_spark_environment_and_timezone(spark_session) -> None:
    """Verify existing Spark installation is detected and UTC timezone is configured."""
    env = inspect_spark_environment()
    assert env["spark_home"]
    assert env["java_home"]
    assert spark_session.version.startswith("3.")
    assert spark_session.conf.get("spark.sql.session.timeZone") == "UTC"


def test_schema_contracts_build_spark_types() -> None:
    """Verify PySpark StructTypes match Phase 1 JSON schema contracts."""
    raw_schema = build_raw_consumption_schema()
    curated_schema = build_curated_consumption_schema()
    tariffs_schema = build_tariffs_schema()

    assert [f.name for f in raw_schema.fields] == [
        "LCLid",
        "stdorToU",
        "DateTime",
        "KWH/hh (per half hour) ",
    ]
    assert [f.name for f in curated_schema.fields] == [
        "lcl_id",
        "tariff_type",
        "measured_at",
        "kwh_hh",
        "year",
        "month",
    ]
    assert [f.name for f in tariffs_schema.fields] == [
        "tariff_datetime",
        "tariff_period",
    ]


def test_standardize_validate_and_quarantine(spark_session, tmp_path: Path) -> None:
    """Ensure valid zeros and 'Null' tokens are handled properly while invalid rows quarantine."""
    cfg = _make_sandbox_config(tmp_path)
    csv_file = cfg.raw_consumption_dir / "sample_0.csv"
    header = "LCLid,stdorToU,DateTime,KWH/hh (per half hour) "
    rows = [
        header,
        "MAC000001,Std,2013-01-01 00:00:00.0000000, 0 ",        # valid zero
        "MAC000001,ToU,2013-01-01 00:30:00.0000000, 0.425 ",    # valid positive
        "MAC000001,ToU,2013-01-01 01:00:00.0000000,Null",       # valid missing Null token
        "MAC000001,Std,2013-01-01 01:30:00.0000000, -0.5 ",     # invalid negative
        "MAC000001,Std,2013-01-01 02:00:00.0000000, abc",       # invalid non-numeric
        "MAC000001,Std,bad-date, 0.1",                          # invalid timestamp
        "BADID,Std,2013-01-01 02:30:00.0000000, 0.1",           # invalid lcl_id
        "MAC000001,Other,2013-01-01 03:00:00.0000000, 0.1",     # unexpected tariff_type
        header,                                                 # embedded header
    ]
    csv_file.write_text("\n".join(rows) + "\n", encoding="utf-8")

    raw_df, _ = ingest_raw_consumption(spark_session, config=cfg)
    annotated_df, valid_df, invalid_df = standardize_and_validate_consumption(raw_df, config=cfg)
    metrics = compute_pre_dedup_quality_metrics(annotated_df)

    assert metrics["total_raw_rows"] == 9
    assert metrics["embedded_header_rows"] == 1
    assert metrics["data_rows"] == 8
    assert metrics["valid_rows"] == 3
    assert metrics["invalid_rows"] == 5
    assert metrics["missing_kwh_null_rows"] == 1
    assert metrics["zero_kwh_rows"] == 1
    assert metrics["negative_kwh_rows"] == 1
    assert metrics["non_numeric_kwh_rows"] == 1
    assert metrics["invalid_datetime_rows"] == 1
    assert metrics["invalid_lclid_rows"] == 1
    assert metrics["unexpected_tariff_rows"] == 1

    assert valid_df.count() == 3
    assert invalid_df.count() == 5


def test_cross_file_deduplication_and_parquet_partitioning(spark_session, tmp_path: Path) -> None:
    """Verify distributed deduplication across files, conflict detection, and year/month Parquet."""
    cfg = _make_sandbox_config(tmp_path)
    header = "LCLid,stdorToU,DateTime,KWH/hh (per half hour) "

    (cfg.raw_consumption_dir / "part_0.csv").write_text(
        "\n".join([
            header,
            "MAC000010,ToU,2013-05-01 10:00:00.0000000, 0.5",
            "MAC000010,ToU,2013-05-01 10:30:00.0000000, 0.2",
            "MAC000010,ToU,2012-12-31 23:30:00.0000000, 0.0",
        ]) + "\n",
        encoding="utf-8",
    )
    (cfg.raw_consumption_dir / "part_1.csv").write_text(
        "\n".join([
            header,
            "MAC000010,ToU,2013-05-01 10:00:00.0000000, 0.5",   # cross-file exact duplicate
            "MAC000010,ToU,2013-05-01 10:30:00.0000000, 0.9",   # cross-file conflicting duplicate
        ]) + "\n",
        encoding="utf-8",
    )

    raw_df, _ = ingest_raw_consumption(spark_session, config=cfg)
    _, valid_df, _ = standardize_and_validate_consumption(raw_df, config=cfg)
    dedup_info = deduplicate_and_write_parquet(spark_session, valid_df, config=cfg, use_staging=True)

    assert dedup_info["rows_before_dedup"] == 5
    assert dedup_info["rows_after_dedup"] == 3
    assert dedup_info["key_duplicates_removed"] == 2
    assert dedup_info["conflicting_keys_count"] == 1
    assert cfg.quarantine_conflicts_dir.exists()

    pq_df = spark_session.read.parquet(str(cfg.parquet_consumption_dir))
    assert pq_df.count() == 3
    assert (cfg.parquet_consumption_dir / "year=2012" / "month=12").exists()
    assert (cfg.parquet_consumption_dir / "year=2013" / "month=5").exists()


def test_2013_tou_only_tariff_enrichment_and_spark_sql(spark_session, tmp_path: Path) -> None:
    """Verify tariff enrichment strictly targets 2013 ToU records and Spark SQL queries run."""
    cfg = _make_sandbox_config(tmp_path)
    header = "LCLid,stdorToU,DateTime,KWH/hh (per half hour) "
    (cfg.raw_consumption_dir / "part_0.csv").write_text(
        "\n".join([
            header,
            "MAC000001,ToU,2012-12-31 23:30:00.0000000, 0.2",  # 2012 ToU -> excluded
            "MAC000001,ToU,2013-06-01 00:00:00.0000000, 0.3",  # 2013 ToU -> included (Low)
            "MAC000001,ToU,2013-06-01 18:00:00.0000000, 1.2",  # 2013 ToU -> included (High)
            "MAC000002,Std,2013-06-01 18:00:00.0000000, 0.8",  # 2013 Std -> excluded
            "MAC000001,ToU,2014-01-01 00:00:00.0000000, 0.4",  # 2014 ToU -> excluded
        ]) + "\n",
        encoding="utf-8",
    )

    raw_df, _ = ingest_raw_consumption(spark_session, config=cfg)
    _, valid_df, _ = standardize_and_validate_consumption(raw_df, config=cfg)
    deduplicate_and_write_parquet(spark_session, valid_df, config=cfg, use_staging=False)
    consumption_df = spark_session.read.parquet(str(cfg.parquet_consumption_dir))

    tariffs_df = spark_session.createDataFrame(
        [
            ("2013-06-01 00:00:00", "Low"),
            ("2013-06-01 18:00:00", "High"),
        ],
        ["tariff_datetime", "tariff_period"],
    ).selectExpr("to_timestamp(tariff_datetime) as tariff_datetime", "tariff_period")

    enriched_df, metrics = enrich_2013_tou_with_tariffs(
        consumption_df,
        tariffs_df,
        config=cfg,
        write_parquet=True,
    )
    assert metrics["tou_2013_total_rows"] == 2
    assert metrics["matched_rows"] == 2
    assert metrics["unmatched_rows"] == 0
    assert metrics["tariff_period_row_counts"] == {"Low": 1, "High": 1}

    register_sql_views(spark_session, consumption_df, tariffs_df, enriched_df)
    results = execute_spark_sql_queries(spark_session)

    assert results["global_kpis"]["total_records"] == 5
    assert results["global_kpis"]["distinct_meters"] == 2
    assert len(results["std_vs_tou_2013"]) == 2
    assert len(results["tou_2013_by_tariff_period"]) == 2


def test_real_phase2_parquet_and_manifest_if_present(spark_session) -> None:
    """Validate real Phase 2 Parquet outputs and manifest once the full pipeline has run."""
    cfg = get_spark_config()
    manifest_path = cfg.metadata_dir / "phase2_spark_manifest.json"
    if not manifest_path.exists():
        pytest.skip("Full Phase 2 pipeline has not been executed yet.")

    manifest = load_json(manifest_path)
    assert manifest["csv_files_processed"] == 168
    assert manifest["pre_dedup_quality_metrics"]["invalid_rows"] == 0
    assert manifest["deduplication_and_parquet"]["rows_after_dedup"] > 167_000_000
    assert manifest["tou_2013_enrichment"]["match_rate_pct"] > 99.999
    assert manifest["tou_2013_enrichment"]["matched_rows"] == 18_879_437
    assert manifest["tou_2013_enrichment"]["unmatched_rows"] == 5

    pq_df = spark_session.read.parquet(str(cfg.parquet_consumption_dir))
    assert set(pq_df.columns) == {"lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"}
    assert cfg.parquet_tariffs_dir.exists()
    assert cfg.parquet_tou_2013_enriched_dir.exists()
    assert (cfg.phase2_reports_dir / "spark_sql_results.json").exists()
