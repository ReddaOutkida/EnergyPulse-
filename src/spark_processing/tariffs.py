"""Tariffs loading, Parquet export, and 2013 ToU enrichment."""

from __future__ import annotations

from typing import Any

from src.data_ingestion.prepare_data import prepare_tariffs_clean
from src.data_ingestion.utils import get_logger

from .config import SparkProcessingConfig, get_spark_config
from .ingestion import measure_directory_stats
from .schemas import build_tariffs_schema
from .spark_session import ensure_pyspark_on_path

ensure_pyspark_on_path()

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

logger = get_logger("energypulse.spark_tariffs")


def load_and_write_tariffs_parquet(
    spark: SparkSession,
    config: SparkProcessingConfig | None = None,
) -> tuple[DataFrame, dict[str, Any]]:
    """Load standardized 2013 ToU tariffs and persist them to Parquet."""
    cfg = config or get_spark_config()
    if not cfg.tariffs_clean_csv_path.exists():
        logger.info("Generating clean 2013 tariffs CSV from Phase 1 workbook...")
        prepare_tariffs_clean(cfg.to_ingestion_config())

    tariffs_schema = build_tariffs_schema(cfg)
    tariffs_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(tariffs_schema)
        .load(str(cfg.tariffs_clean_csv_path))
    )

    row_count = tariffs_df.count()
    null_count = tariffs_df.filter(
        F.col("tariff_datetime").isNull() | F.col("tariff_period").isNull()
    ).count()
    if row_count != 17520 or null_count != 0:
        raise ValueError(
            f"Unexpected 2013 tariffs integrity check: rows={row_count}, nulls={null_count}"
        )

    tariffs_df.coalesce(1).write.mode("overwrite").parquet(str(cfg.parquet_tariffs_dir))
    parquet_tariffs = spark.read.parquet(str(cfg.parquet_tariffs_dir))
    stats = measure_directory_stats(cfg.parquet_tariffs_dir)

    period_counts = {
        row["tariff_period"]: int(row["cnt"])
        for row in parquet_tariffs.groupBy("tariff_period").count().withColumnRenamed("count", "cnt").collect()
    }
    logger.info(
        "Tariffs Parquet ready: %d rows (%s), periods=%s",
        row_count,
        stats["size_human"],
        period_counts,
    )
    return parquet_tariffs, {
        "row_count": int(row_count),
        "null_count": int(null_count),
        "period_counts": period_counts,
        "parquet_dir": str(cfg.parquet_tariffs_dir),
        "parquet_stats": stats,
    }


def enrich_2013_tou_with_tariffs(
    consumption_df: DataFrame,
    tariffs_df: DataFrame,
    config: SparkProcessingConfig | None = None,
    write_parquet: bool = True,
) -> tuple[DataFrame, dict[str, Any]]:
    """Enrich ONLY 2013 Time-of-Use (ToU) consumption rows with Tariffs.xlsx periods.

    Per Phase 1 constraints, Tariffs.xlsx strictly covers calendar year 2013 at
    30-minute intervals and applies exclusively to dynamic ``ToU`` meters.
    """
    cfg = config or get_spark_config()

    tou_2013_df = consumption_df.filter(
        (F.col("year") == 2013) & (F.col("tariff_type") == "ToU")
    )

    enriched_df = tou_2013_df.join(
        F.broadcast(tariffs_df),
        tou_2013_df["measured_at"] == tariffs_df["tariff_datetime"],
        how="left",
    ).select(
        tou_2013_df["lcl_id"],
        tou_2013_df["tariff_type"],
        tou_2013_df["measured_at"],
        tou_2013_df["kwh_hh"],
        F.col("tariff_period"),
        tou_2013_df["year"],
        tou_2013_df["month"],
    )

    if write_parquet:
        logger.info("Writing 2013 ToU enriched Parquet -> %s", cfg.parquet_tou_2013_enriched_dir)
        expected_schema = enriched_df.schema
        (
            enriched_df.repartition(F.col("month"))
            .write.mode("overwrite")
            .partitionBy("month")
            .parquet(str(cfg.parquet_tou_2013_enriched_dir))
        )
        enriched_out = (
            consumption_df.sparkSession.read.schema(expected_schema)
            .parquet(str(cfg.parquet_tou_2013_enriched_dir))
        )
    else:
        enriched_out = enriched_df

    summary_row = enriched_out.agg(
        F.count(F.lit(1)).alias("tou_2013_total_rows"),
        F.sum(F.when(F.col("tariff_period").isNotNull(), 1).otherwise(0)).alias("matched_rows"),
        F.sum(F.when(F.col("tariff_period").isNull(), 1).otherwise(0)).alias("unmatched_rows"),
        F.countDistinct("lcl_id").alias("distinct_tou_2013_meters"),
    ).collect()[0]

    period_counts = {
        (row["tariff_period"] or "UNMATCHED"): int(row["cnt"])
        for row in enriched_out.groupBy("tariff_period").count().withColumnRenamed("count", "cnt").collect()
    }

    metrics = {
        "filter_applied": "year == 2013 AND tariff_type == 'ToU'",
        "tou_2013_total_rows": int(summary_row["tou_2013_total_rows"] or 0),
        "matched_rows": int(summary_row["matched_rows"] or 0),
        "unmatched_rows": int(summary_row["unmatched_rows"] or 0),
        "match_rate_pct": round(
            float(summary_row["matched_rows"] or 0)
            / float(summary_row["tou_2013_total_rows"])
            * 100.0,
            6,
        )
        if summary_row["tou_2013_total_rows"]
        else 0.0,
        "distinct_tou_2013_meters": int(summary_row["distinct_tou_2013_meters"] or 0),
        "tariff_period_row_counts": period_counts,
        "parquet_dir": str(cfg.parquet_tou_2013_enriched_dir) if write_parquet else None,
        "parquet_stats": measure_directory_stats(cfg.parquet_tou_2013_enriched_dir) if write_parquet else None,
    }
    logger.info(
        "2013 ToU tariff enrichment: %d rows, matched=%d, unmatched=%d",
        metrics["tou_2013_total_rows"],
        metrics["matched_rows"],
        metrics["unmatched_rows"],
    )
    return enriched_out, metrics
