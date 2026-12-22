"""EnergyPulse Phase 2 — Distributed data processing with Apache Spark."""

from .config import SparkProcessingConfig, get_spark_config
from .spark_session import create_spark_session, ensure_pyspark_on_path, stop_spark_session

__all__ = [
    "SparkProcessingConfig",
    "get_spark_config",
    "ensure_pyspark_on_path",
    "create_spark_session",
    "stop_spark_session",
]
