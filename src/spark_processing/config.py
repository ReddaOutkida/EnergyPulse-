"""Configuration and path definitions for EnergyPulse Phase 2 Spark processing."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from src.data_ingestion.config import PROJECT_ROOT, IngestionConfig, get_config


@dataclass(frozen=True)
class SparkProcessingConfig:
    """Immutable paths and Spark parameters for Phase 2 distributed processing."""

    project_root: Path = PROJECT_ROOT
    raw_consumption_dir: Path = PROJECT_ROOT / "data" / "raw" / "consumption"
    raw_tariffs_dir: Path = PROJECT_ROOT / "data" / "raw" / "tariffs"
    dataset_dir: Path = PROJECT_ROOT / "dataset"
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    metadata_dir: Path = PROJECT_ROOT / "data" / "metadata"

    parquet_consumption_dir: Path = PROJECT_ROOT / "data" / "processed" / "consumption_parquet"
    parquet_tariffs_dir: Path = PROJECT_ROOT / "data" / "processed" / "tariffs_2013_parquet"
    parquet_tou_2013_enriched_dir: Path = (
        PROJECT_ROOT / "data" / "processed" / "consumption_2013_tou_enriched_parquet"
    )
    quarantine_invalid_dir: Path = (
        PROJECT_ROOT / "data" / "processed" / "quarantine" / "consumption_invalid"
    )
    quarantine_conflicts_dir: Path = (
        PROJECT_ROOT / "data" / "processed" / "quarantine" / "dedup_key_conflicts"
    )
    spark_stage_dir: Path = PROJECT_ROOT / "data" / "processed" / "_tmp_dedup_stage"
    spark_local_dir: Path = PROJECT_ROOT / "data" / ".spark_tmp"
    spark_warehouse_dir: Path = PROJECT_ROOT / "data" / "processed" / "spark_warehouse"
    metastore_db_dir: Path = PROJECT_ROOT / "data" / "processed" / "spark_metastore_db"

    phase2_reports_dir: Path = PROJECT_ROOT / "reports" / "spark_processing"
    phase2_figures_dir: Path = PROJECT_ROOT / "reports" / "spark_processing" / "figures"

    # Spark local tuning sized safely for 4 logical cores / 8 GB RAM hosts
    app_name: str = "EnergyPulse-Phase2-Spark"
    master: str = "local[*]"
    driver_memory: str = "2g"
    shuffle_partitions: int = 128
    compression_codec: str = "snappy"
    session_timezone: str = "UTC"

    # Validated Phase 1 thresholds & rules
    expected_csv_count: int = 168
    high_outlier_threshold_kwh: float = 20.0
    min_required_free_gb: float = 3.5

    @property
    def consumption_schema_path(self) -> Path:
        """Return Phase 1 consumption schema contract JSON path."""
        return self.metadata_dir / "consumption_schema.json"

    @property
    def tariffs_schema_path(self) -> Path:
        """Return Phase 1 tariffs schema contract JSON path."""
        return self.metadata_dir / "tariffs_schema.json"

    @property
    def tariffs_clean_csv_path(self) -> Path:
        """Return Phase 1 standardized 2013 tariffs CSV path."""
        return self.processed_dir / "tariffs_2013_clean.csv"

    def to_ingestion_config(self) -> IngestionConfig:
        """Return a matching Phase 1 IngestionConfig anchored at the same directories."""
        base = get_config()
        return IngestionConfig(
            project_root=self.project_root,
            dataset_dir=self.dataset_dir,
            consumption_zip_name=base.consumption_zip_name,
            tariffs_excel_name=base.tariffs_excel_name,
            raw_consumption_dir=self.raw_consumption_dir,
            raw_tariffs_dir=self.raw_tariffs_dir,
            processed_dir=self.processed_dir,
            metadata_dir=self.metadata_dir,
            reports_dir=self.project_root / "reports" / "data_quality",
        )


def get_spark_config() -> SparkProcessingConfig:
    """Return the default Phase 2 Spark processing configuration."""
    return SparkProcessingConfig()
