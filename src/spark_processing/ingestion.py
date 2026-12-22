"""Distributed CSV ingestion, validation, deduplication, and Parquet export."""

from __future__ import annotations

from pathlib import Path
import shutil
from typing import Any

from src.data_ingestion.utils import format_bytes, get_logger, list_consumption_csvs

from .config import SparkProcessingConfig, get_spark_config
from .schemas import (
    build_raw_consumption_schema,
    load_consumption_contract,
)
from .spark_session import ensure_pyspark_on_path

ensure_pyspark_on_path()

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import DoubleType  # noqa: E402

logger = get_logger("energypulse.spark_ingestion")


def check_available_disk_space(
    target_path: Path,
    min_free_gb: float,
) -> dict[str, Any]:
    """Verify sufficient free disk space exists before heavy Spark operations."""
    check_path = target_path
    while not check_path.exists() and check_path.parent != check_path:
        check_path = check_path.parent
    usage = shutil.disk_usage(check_path)
    free_gb = usage.free / (1024 ** 3)
    if free_gb < min_free_gb:
        raise RuntimeError(
            f"Insufficient free disk space on {check_path}: "
            f"{free_gb:.2f} GiB free < {min_free_gb:.2f} GiB required."
        )
    return {
        "checked_path": str(check_path),
        "total_bytes": int(usage.total),
        "used_bytes": int(usage.used),
        "free_bytes": int(usage.free),
        "free_gb": round(free_gb, 2),
    }


def measure_directory_stats(directory: Path) -> dict[str, Any]:
    """Compute file count, partition count, and total byte size of a Parquet directory."""
    if not directory.exists():
        return {"exists": False, "file_count": 0, "parquet_file_count": 0, "size_bytes": 0, "size_human": "0.00 B"}
    parquet_files = [p for p in directory.rglob("*.parquet") if p.is_file()]
    all_files = [p for p in directory.rglob("*") if p.is_file()]
    total_bytes = sum(p.stat().st_size for p in parquet_files)
    partition_dirs = {p.parent for p in parquet_files}
    return {
        "exists": True,
        "total_files": len(all_files),
        "parquet_file_count": len(parquet_files),
        "partition_leaf_count": len(partition_dirs),
        "size_bytes": int(total_bytes),
        "size_human": format_bytes(total_bytes),
    }


def ingest_raw_consumption(
    spark: SparkSession,
    config: SparkProcessingConfig | None = None,
    input_paths: list[Path] | None = None,
    max_files: int | None = None,
) -> tuple[DataFrame, list[Path]]:
    """Read raw consumption CSV files with the explicit Phase 1 all-string schema."""
    cfg = config or get_spark_config()
    csv_files = input_paths if input_paths is not None else list_consumption_csvs(cfg.raw_consumption_dir)
    if max_files is not None:
        csv_files = csv_files[:max_files]
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {cfg.raw_consumption_dir}")

    raw_schema = build_raw_consumption_schema(cfg)
    str_paths = [str(p) for p in csv_files]
    raw_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(raw_schema)
        .load(str_paths)
    )
    logger.info("Configured distributed CSV reader for %d files", len(csv_files))
    return raw_df, csv_files


def standardize_and_validate_consumption(
    raw_df: DataFrame,
    config: SparkProcessingConfig | None = None,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Apply Phase 1 schema rules, parse timestamps/numbers, and split valid vs invalid rows."""
    cfg = config or get_spark_config()
    contract = load_consumption_contract(cfg)

    raw_cols = contract["raw_columns"]
    lcl_raw_col, tariff_raw_col, dt_raw_col, kwh_raw_col = raw_cols

    kwh_meta = next(c for c in contract["standardized_columns"] if c["name"] == "kwh_hh")
    null_tokens = [tok.lower() for tok in kwh_meta.get("null_tokens", ["Null", "NULL", "null", ""])]
    allowed_tariffs = next(
        c["allowed_values"] for c in contract["standardized_columns"] if c["name"] == "tariff_type"
    )
    dt_format = next(
        c["source_format"] for c in contract["standardized_columns"] if c["name"] == "measured_at"
    )

    trimmed = raw_df.select(
        F.trim(F.col(f"`{lcl_raw_col}`")).alias("lcl_id_raw"),
        F.trim(F.col(f"`{tariff_raw_col}`")).alias("tariff_type_raw"),
        F.trim(F.col(f"`{dt_raw_col}`")).alias("measured_at_raw"),
        F.trim(F.col(f"`{kwh_raw_col}`")).alias("kwh_raw"),
    )

    is_embedded_header = F.col("lcl_id_raw") == F.lit("LCLid")

    parsed_ts = F.when(
        (F.col("measured_at_raw").isNotNull()) & (F.col("measured_at_raw") != ""),
        F.coalesce(
            F.col("measured_at_raw").cast("timestamp"),
            F.to_timestamp(F.col("measured_at_raw"), dt_format),
            F.to_timestamp(F.col("measured_at_raw"), "yyyy-MM-dd HH:mm:ss"),
        ),
    ).otherwise(F.lit(None).cast("timestamp"))

    is_null_token = F.col("kwh_raw").isNull() | F.lower(F.col("kwh_raw")).isin(null_tokens)
    kwh_numeric = F.when(is_null_token, F.lit(None).cast(DoubleType())).otherwise(
        F.col("kwh_raw").cast(DoubleType())
    )

    valid_id = (
        F.col("lcl_id_raw").isNotNull()
        & (F.col("lcl_id_raw") != "")
        & F.col("lcl_id_raw").rlike(r"^MAC\d+$")
    )
    valid_tariff = F.col("tariff_type_raw").isin(allowed_tariffs)
    valid_dt = parsed_ts.isNotNull()
    is_non_numeric_kwh = (~is_null_token) & kwh_numeric.isNull()
    is_negative_kwh = kwh_numeric.isNotNull() & (kwh_numeric < 0.0)
    valid_kwh = is_null_token | (kwh_numeric.isNotNull() & (kwh_numeric >= 0.0))

    is_valid_record = (~is_embedded_header) & valid_id & valid_tariff & valid_dt & valid_kwh

    rejection_reason = F.concat_ws(
        ";",
        F.when(~valid_id, F.lit("invalid_lcl_id")),
        F.when(~valid_tariff, F.lit("unexpected_tariff_type")),
        F.when(~valid_dt, F.lit("invalid_datetime")),
        F.when(is_non_numeric_kwh, F.lit("non_numeric_kwh")),
        F.when(is_negative_kwh, F.lit("negative_kwh")),
    )

    annotated = trimmed.select(
        F.col("lcl_id_raw").alias("lcl_id"),
        F.col("tariff_type_raw").alias("tariff_type"),
        parsed_ts.alias("measured_at"),
        kwh_numeric.alias("kwh_hh"),
        is_embedded_header.alias("_is_embedded_header"),
        valid_id.alias("_valid_id"),
        valid_tariff.alias("_valid_tariff"),
        valid_dt.alias("_valid_dt"),
        is_null_token.alias("_is_null_token"),
        is_non_numeric_kwh.alias("_is_non_numeric_kwh"),
        is_negative_kwh.alias("_is_negative_kwh"),
        is_valid_record.alias("_is_valid_record"),
        rejection_reason.alias("rejection_reason"),
        F.col("measured_at_raw"),
        F.col("kwh_raw"),
    )

    valid_df = annotated.filter(F.col("_is_valid_record")).select(
        "lcl_id",
        "tariff_type",
        "measured_at",
        "kwh_hh",
    )

    invalid_df = annotated.filter((~F.col("_is_embedded_header")) & (~F.col("_is_valid_record"))).select(
        "lcl_id",
        "tariff_type",
        "measured_at_raw",
        "kwh_raw",
        "rejection_reason",
    )

    return annotated, valid_df, invalid_df


def compute_pre_dedup_quality_metrics(
    annotated_df: DataFrame,
    high_outlier_threshold: float = 20.0,
) -> dict[str, int]:
    """Compute ingestion and validation counts in a single distributed map-side pass."""
    data_only = ~F.col("_is_embedded_header")
    valid_num = F.col("_is_valid_record") & F.col("kwh_hh").isNotNull()

    row = annotated_df.agg(
        F.count(F.lit(1)).alias("total_raw_rows"),
        F.sum(F.when(F.col("_is_embedded_header"), 1).otherwise(0)).alias("embedded_header_rows"),
        F.sum(F.when(data_only, 1).otherwise(0)).alias("data_rows"),
        F.sum(F.when(F.col("_is_valid_record"), 1).otherwise(0)).alias("valid_rows"),
        F.sum(F.when(data_only & (~F.col("_is_valid_record")), 1).otherwise(0)).alias("invalid_rows"),
        F.sum(F.when(data_only & (~F.col("_valid_id")), 1).otherwise(0)).alias("invalid_lclid_rows"),
        F.sum(F.when(data_only & (~F.col("_valid_tariff")), 1).otherwise(0)).alias("unexpected_tariff_rows"),
        F.sum(F.when(data_only & (~F.col("_valid_dt")), 1).otherwise(0)).alias("invalid_datetime_rows"),
        F.sum(F.when(data_only & F.col("_is_null_token"), 1).otherwise(0)).alias("missing_kwh_null_rows"),
        F.sum(F.when(data_only & F.col("_is_non_numeric_kwh"), 1).otherwise(0)).alias("non_numeric_kwh_rows"),
        F.sum(F.when(data_only & F.col("_is_negative_kwh"), 1).otherwise(0)).alias("negative_kwh_rows"),
        F.sum(F.when(valid_num, 1).otherwise(0)).alias("valid_numeric_kwh_rows"),
        F.sum(F.when(valid_num & (F.col("kwh_hh") == 0.0), 1).otherwise(0)).alias("zero_kwh_rows"),
        F.sum(F.when(valid_num & (F.col("kwh_hh") > high_outlier_threshold), 1).otherwise(0)).alias(
            "high_outlier_rows"
        ),
    ).collect()[0]

    return {key: int(row[key] or 0) for key in row.asDict()}


def deduplicate_and_write_parquet(
    spark: SparkSession,
    valid_df: DataFrame,
    config: SparkProcessingConfig | None = None,
    use_staging: bool = True,
) -> dict[str, Any]:
    """Deduplicate globally on (lcl_id, measured_at), check conflicts, and write partitioned Parquet."""
    cfg = config or get_spark_config()

    grouped = valid_df.groupBy("lcl_id", "measured_at").agg(
        F.count(F.lit(1)).alias("_key_count"),
        F.min("tariff_type").alias("_min_tariff"),
        F.max("tariff_type").alias("tariff_type"),
        F.min("kwh_hh").alias("_min_kwh"),
        F.max("kwh_hh").alias("kwh_hh"),
        F.count("kwh_hh").alias("_non_null_kwh_count"),
    )

    has_conflict = (F.col("_key_count") > 1) & (
        F.coalesce(F.col("_min_tariff") != F.col("tariff_type"), F.lit(False))
        | F.coalesce(F.col("_min_kwh") != F.col("kwh_hh"), F.lit(False))
        | ((F.col("_non_null_kwh_count") > 0) & (F.col("_non_null_kwh_count") < F.col("_key_count")))
    )

    dedup_staged_df = grouped.select(
        "lcl_id",
        "tariff_type",
        "measured_at",
        "kwh_hh",
        F.year("measured_at").alias("year"),
        F.month("measured_at").alias("month"),
        "_key_count",
        has_conflict.alias("_has_conflict"),
        "_min_kwh",
        F.col("kwh_hh").alias("_max_kwh"),
        "_min_tariff",
        F.col("tariff_type").alias("_max_tariff"),
    )

    if use_staging:
        if cfg.spark_stage_dir.exists():
            shutil.rmtree(cfg.spark_stage_dir)
        logger.info("Running global distributed deduplication shuffle -> %s", cfg.spark_stage_dir)
        dedup_staged_df.write.mode("overwrite").parquet(str(cfg.spark_stage_dir))
        staged = spark.read.parquet(str(cfg.spark_stage_dir))
    else:
        staged = dedup_staged_df.cache()

    try:
        agg_row = staged.agg(
            F.sum("_key_count").alias("rows_before_dedup"),
            F.count(F.lit(1)).alias("rows_after_dedup"),
            F.sum(F.when(F.col("_key_count") > 1, 1).otherwise(0)).alias("duplicate_keys_affected"),
            F.sum(F.when(F.col("_has_conflict"), 1).otherwise(0)).alias("conflicting_keys_count"),
        ).collect()[0]

        rows_before = int(agg_row["rows_before_dedup"] or 0)
        rows_after = int(agg_row["rows_after_dedup"] or 0)
        dup_keys_affected = int(agg_row["duplicate_keys_affected"] or 0)
        conflicting_keys = int(agg_row["conflicting_keys_count"] or 0)
        duplicates_removed = rows_before - rows_after

        if conflicting_keys > 0:
            logger.warning("Detected %d conflicting (lcl_id, measured_at) keys; exporting to %s", conflicting_keys, cfg.quarantine_conflicts_dir)
            staged.filter(F.col("_has_conflict")).write.mode("overwrite").parquet(
                str(cfg.quarantine_conflicts_dir)
            )
        elif cfg.quarantine_conflicts_dir.exists():
            shutil.rmtree(cfg.quarantine_conflicts_dir)

        logger.info(
            "Writing deduplicated Parquet (%d rows) partitioned by (year, month) -> %s",
            rows_after,
            cfg.parquet_consumption_dir,
        )
        curated_df = staged.select(
            "lcl_id",
            "tariff_type",
            "measured_at",
            "kwh_hh",
            "year",
            "month",
        )
        (
            curated_df.repartition(F.col("year"), F.col("month"))
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(str(cfg.parquet_consumption_dir))
        )
    finally:
        if use_staging and cfg.spark_stage_dir.exists():
            shutil.rmtree(cfg.spark_stage_dir, ignore_errors=True)
        elif not use_staging:
            staged.unpersist()

    parquet_stats = measure_directory_stats(cfg.parquet_consumption_dir)
    logger.info(
        "Parquet export complete: %d rows, %s across %d files (%d partitions)",
        rows_after,
        parquet_stats["size_human"],
        parquet_stats["parquet_file_count"],
        parquet_stats["partition_leaf_count"],
    )

    return {
        "rows_before_dedup": rows_before,
        "rows_after_dedup": rows_after,
        "key_duplicates_removed": duplicates_removed,
        "duplicate_keys_affected": dup_keys_affected,
        "conflicting_keys_count": conflicting_keys,
        "dedup_rate_pct": round((duplicates_removed / rows_before * 100.0), 6) if rows_before else 0.0,
        "parquet_dir": str(cfg.parquet_consumption_dir),
        "parquet_stats": parquet_stats,
    }
