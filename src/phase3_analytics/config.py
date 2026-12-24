"""Configuration and path definitions for EnergyPulse Phase 3."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from src.data_ingestion.config import PROJECT_ROOT
from src.spark_processing.config import SparkProcessingConfig, get_spark_config


@dataclass(frozen=True)
class Phase3Config:
    """Immutable paths and parameters for Phase 3 analytics, MLlib, GraphFrames, and Streaming."""

    project_root: Path = PROJECT_ROOT
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    phase3_data_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3"
    mllib_models_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3" / "models"
    streaming_input_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3" / "streaming_replay_input"
    streaming_checkpoint_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3" / "streaming_checkpoint"
    streaming_output_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3" / "streaming_output"
    spark_checkpoint_dir: Path = PROJECT_ROOT / "data" / "processed" / "phase3" / "spark_checkpoints"

    metadata_dir: Path = PROJECT_ROOT / "data" / "metadata" / "phase3"
    reports_dir: Path = PROJECT_ROOT / "reports" / "phase3"
    figures_dir: Path = PROJECT_ROOT / "reports" / "phase3" / "figures"
    screenshots_dir: Path = PROJECT_ROOT / "reports" / "phase3" / "screenshots"

    # Reuse Phase 2 Parquet datasets
    parquet_consumption_dir: Path = PROJECT_ROOT / "data" / "processed" / "consumption_parquet"
    parquet_tariffs_dir: Path = PROJECT_ROOT / "data" / "processed" / "tariffs_2013_parquet"
    parquet_tou_2013_enriched_dir: Path = (
        PROJECT_ROOT / "data" / "processed" / "consumption_2013_tou_enriched_parquet"
    )

    # Analytical parameters
    anomaly_zscore_threshold: float = 4.0
    anomaly_min_kwh: float = 1.5
    kmeans_k: int = 4
    forecast_split_date: str = "2013-11-01 00:00:00"
    graph_max_meters: int = 240
    graph_similarity_threshold: float = 0.975
    graph_top_k_neighbors: int = 5
    streaming_batch_count: int = 12
    streaming_high_alert_kwh: float = 2.0

    def to_spark_config(
        self,
        driver_memory: str = "2g",
        shuffle_partitions: int = 64,
    ) -> SparkProcessingConfig:
        """Build a matching SparkProcessingConfig for Phase 3 Spark execution."""
        base = get_spark_config()
        return SparkProcessingConfig(
            project_root=self.project_root,
            raw_consumption_dir=base.raw_consumption_dir,
            raw_tariffs_dir=base.raw_tariffs_dir,
            dataset_dir=base.dataset_dir,
            processed_dir=self.processed_dir,
            metadata_dir=base.metadata_dir,
            parquet_consumption_dir=self.parquet_consumption_dir,
            parquet_tariffs_dir=self.parquet_tariffs_dir,
            parquet_tou_2013_enriched_dir=self.parquet_tou_2013_enriched_dir,
            spark_warehouse_dir=base.spark_warehouse_dir,
            metastore_db_dir=base.metastore_db_dir,
            driver_memory=driver_memory,
            shuffle_partitions=shuffle_partitions,
        )

    def ensure_directories(self) -> None:
        """Create all Phase 3 output, metadata, and report directories."""
        for directory in (
            self.phase3_data_dir,
            self.mllib_models_dir,
            self.streaming_input_dir,
            self.streaming_checkpoint_dir,
            self.streaming_output_dir,
            self.spark_checkpoint_dir,
            self.metadata_dir,
            self.reports_dir,
            self.figures_dir,
            self.screenshots_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


def get_phase3_config() -> Phase3Config:
    """Return the default Phase 3 configuration."""
    return Phase3Config()
