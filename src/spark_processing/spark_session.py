"""Spark environment discovery and SparkSession lifecycle management."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import sys
from typing import Any, Iterator

from src.data_ingestion.utils import get_logger

from .config import SparkProcessingConfig, get_spark_config

logger = get_logger("energypulse.spark_session")


def ensure_pyspark_on_path() -> dict[str, str]:
    """Ensure local SPARK_HOME PySpark and Py4J libraries are importable."""
    spark_home = os.environ.get("SPARK_HOME", "").strip()
    if spark_home:
        spark_python = Path(spark_home) / "python"
        if spark_python.exists() and str(spark_python) not in sys.path:
            sys.path.insert(0, str(spark_python))
        lib_dir = spark_python / "lib"
        if lib_dir.exists():
            for py4j_zip in sorted(lib_dir.glob("py4j-*.zip")):
                if str(py4j_zip) not in sys.path:
                    sys.path.insert(0, str(py4j_zip))

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    return {
        "python_executable": sys.executable,
        "python_version": sys.version.split()[0],
        "java_home": os.environ.get("JAVA_HOME", ""),
        "spark_home": spark_home,
        "hadoop_home": os.environ.get("HADOOP_HOME", ""),
    }


def inspect_spark_environment() -> dict[str, Any]:
    """Collect verified Java, Spark, Hadoop, and Python environment metadata."""
    env_info = ensure_pyspark_on_path()
    import pyspark  # noqa: PLC0415

    env_info["pyspark_version"] = pyspark.__version__
    env_info["pyspark_location"] = str(Path(pyspark.__file__).resolve())
    return env_info


def ensure_phase2_directories(config: SparkProcessingConfig | None = None) -> None:
    """Ensure all Phase 2 output, metadata, warehouse, and report directories exist."""
    cfg = config or get_spark_config()
    for path in (
        cfg.processed_dir,
        cfg.metadata_dir,
        cfg.phase2_reports_dir,
        cfg.phase2_figures_dir,
        cfg.spark_local_dir,
        cfg.spark_warehouse_dir,
    ):
        path.mkdir(parents=True, exist_ok=True)


def create_spark_session(
    config: SparkProcessingConfig | None = None,
    app_name: str | None = None,
    master: str | None = None,
    driver_memory: str | None = None,
    shuffle_partitions: int | None = None,
    enable_hive: bool = True,
):
    """Create and configure a local SparkSession reusing the existing Spark installation."""
    env_info = ensure_pyspark_on_path()
    cfg = config or get_spark_config()
    ensure_phase2_directories(cfg)

    from pyspark.sql import SparkSession  # noqa: PLC0415

    builder = (
        SparkSession.builder.appName(app_name or cfg.app_name)
        .master(master or cfg.master)
        .config("spark.driver.memory", driver_memory or cfg.driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions if shuffle_partitions is not None else cfg.shuffle_partitions),
        )
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", cfg.compression_codec)
        .config("spark.sql.session.timeZone", cfg.session_timezone)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.local.dir", str(cfg.spark_local_dir))
        .config("spark.ui.showConsoleProgress", "false")
    )

    if enable_hive:
        metastore_path = cfg.metastore_db_dir.resolve().as_posix()
        derby_home = cfg.processed_dir.resolve().as_posix()
        builder = (
            builder.config("spark.sql.warehouse.dir", cfg.spark_warehouse_dir.resolve().as_uri())
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={metastore_path};create=true",
            )
            .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_home}")
            .enableHiveSupport()
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "SparkSession initialized: version=%s, master=%s, python=%s, timezone=%s",
        spark.version,
        spark.sparkContext.master,
        env_info["python_version"],
        cfg.session_timezone,
    )
    return spark


def stop_spark_session(
    spark: Any,
    cleanup_local_dir: bool = True,
    config: SparkProcessingConfig | None = None,
) -> None:
    """Stop a SparkSession cleanly and optionally remove temporary local scratch files."""
    cfg = config or get_spark_config()
    try:
        if spark is not None:
            spark.stop()
    finally:
        if cleanup_local_dir and cfg.spark_local_dir.exists():
            shutil.rmtree(cfg.spark_local_dir, ignore_errors=True)


@contextmanager
def managed_spark_session(
    config: SparkProcessingConfig | None = None,
    **kwargs: Any,
) -> Iterator[Any]:
    """Context manager guaranteeing clean SparkSession shutdown and temp cleanup."""
    cfg = config or get_spark_config()
    spark = create_spark_session(config=cfg, **kwargs)
    try:
        yield spark
    finally:
        stop_spark_session(spark, cleanup_local_dir=True, config=cfg)
