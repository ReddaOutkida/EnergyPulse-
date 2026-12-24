"""Advanced energy consumption analytics across meters, seasons, and 2013 tariffs (F03-F07)."""

from __future__ import annotations

from typing import Any

import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.spark_session import ensure_pyspark_on_path

from .config import Phase3Config, get_phase3_config

ensure_pyspark_on_path()

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

logger = get_logger("energypulse.phase3.advanced_energy")


def _rows_to_dicts(df: DataFrame) -> list[dict[str, Any]]:
    """Convert a small aggregated Spark DataFrame into JSON-safe dictionaries."""
    out: list[dict[str, Any]] = []
    for row in df.collect():
        item: dict[str, Any] = {}
        for k, v in row.asDict(recursive=True).items():
            if hasattr(v, "isoformat"):
                item[k] = v.isoformat()
            elif hasattr(v, "item"):
                item[k] = v.item()
            else:
                item[k] = v
        out.append(item)
    return out


def _season_expr(month_col: str = "month") -> Any:
    """Map calendar month (1..12) to meteorological season label."""
    m = F.col(month_col)
    return (
        F.when(m.isin(12, 1, 2), F.lit("Winter"))
        .when(m.isin(3, 4, 5), F.lit("Spring"))
        .when(m.isin(6, 7, 8), F.lit("Summer"))
        .otherwise(F.lit("Autumn"))
    )


def compute_meter_profiles(
    consumption_df: DataFrame,
    config: Phase3Config | None = None,
) -> tuple[DataFrame, dict[str, Any]]:
    """Compute per-meter descriptive statistics, regularity (CV), and behavioral segments."""
    cfg = config or get_phase3_config()

    profiles = (
        consumption_df.groupBy("lcl_id", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("measurement_count"),
            F.count("kwh_hh").alias("valid_kwh_count"),
            F.sum(F.when(F.col("kwh_hh") == 0.0, 1).otherwise(0)).alias("zero_kwh_count"),
            F.sum(F.when(F.col("kwh_hh").isNull(), 1).otherwise(0)).alias("null_kwh_count"),
            F.round(F.sum("kwh_hh"), 4).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
            F.round(F.stddev_pop("kwh_hh"), 6).alias("stddev_kwh"),
            F.round(F.min("kwh_hh"), 6).alias("min_kwh"),
            F.round(F.max("kwh_hh"), 6).alias("max_kwh"),
            F.countDistinct(F.to_date("measured_at")).alias("active_days"),
            F.min("measured_at").alias("first_measured_at"),
            F.max("measured_at").alias("last_measured_at"),
        )
        .withColumn(
            "cv_variability",
            F.when(
                (F.col("mean_kwh").isNotNull()) & (F.col("mean_kwh") > 0),
                F.round(F.col("stddev_kwh") / F.col("mean_kwh"), 4),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "zero_pct",
            F.when(
                F.col("valid_kwh_count") > 0,
                F.round(F.col("zero_kwh_count") * 100.0 / F.col("valid_kwh_count"), 4),
            ).otherwise(F.lit(0.0)),
        )
    )

    q_row = profiles.selectExpr(
        "percentile_approx(mean_kwh, array(0.25, 0.50, 0.75), 1000) AS q"
    ).collect()[0]["q"]
    q25, q50, q75 = float(q_row[0]), float(q_row[1]), float(q_row[2])

    profiles_segmented = profiles.withColumn(
        "consumption_tier",
        F.when(F.col("mean_kwh") <= q25, F.lit("Low"))
        .when(F.col("mean_kwh") <= q50, F.lit("Moderate"))
        .when(F.col("mean_kwh") <= q75, F.lit("High"))
        .otherwise(F.lit("Very High")),
    )

    out_parquet = cfg.phase3_data_dir / "meter_profiles.parquet"
    profiles_segmented.coalesce(2).write.mode("overwrite").parquet(str(out_parquet))
    saved_profiles = consumption_df.sparkSession.read.parquet(str(out_parquet))

    tier_summary = _rows_to_dicts(
        saved_profiles.groupBy("consumption_tier", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("meter_count"),
            F.round(F.avg("mean_kwh"), 6).alias("avg_meter_mean_kwh"),
            F.round(F.avg("cv_variability"), 4).alias("avg_cv"),
            F.round(F.sum("total_kwh"), 2).alias("tier_total_kwh"),
        )
        .orderBy("consumption_tier", "tariff_type")
    )

    top_15 = _rows_to_dicts(saved_profiles.orderBy(F.col("total_kwh").desc()).limit(15))
    bottom_15 = _rows_to_dicts(
        saved_profiles.filter(F.col("valid_kwh_count") >= 1000)
        .orderBy(F.col("mean_kwh").asc())
        .limit(15)
    )

    return saved_profiles, {
        "meter_count": saved_profiles.count(),
        "mean_kwh_quartiles": {"q25": round(q25, 6), "q50": round(q50, 6), "q75": round(q75, 6)},
        "tier_summary": tier_summary,
        "top_15_meters": top_15,
        "lowest_15_active_meters": bottom_15,
        "parquet_path": str(out_parquet),
    }


def compute_temporal_and_seasonal_analytics(
    consumption_df: DataFrame,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Compute daily time series and seasonal/hourly/day-type breakdowns."""
    cfg = config or get_phase3_config()

    enriched_time = (
        consumption_df.withColumn("measure_date", F.to_date("measured_at"))
        .withColumn("hour_of_day", F.hour("measured_at"))
        .withColumn(
            "day_type",
            F.when(F.dayofweek("measured_at").isin(1, 7), F.lit("Weekend")).otherwise(
                F.lit("Weekday")
            ),
        )
        .withColumn("season", _season_expr("month"))
    )

    daily_df = (
        enriched_time.groupBy("measure_date", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("record_count"),
            F.countDistinct("lcl_id").alias("active_meters"),
            F.round(F.sum("kwh_hh"), 2).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
        )
        .orderBy("measure_date", "tariff_type")
    )
    daily_parquet = cfg.phase3_data_dir / "daily_consumption_summary.parquet"
    daily_df.coalesce(1).write.mode("overwrite").parquet(str(daily_parquet))

    seasonal_hourly_df = (
        enriched_time.groupBy("season", "day_type", "hour_of_day", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("record_count"),
            F.round(F.sum("kwh_hh"), 2).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
        )
        .orderBy("season", "day_type", "hour_of_day", "tariff_type")
    )
    seasonal_hourly_rows = _rows_to_dicts(seasonal_hourly_df)
    pd.DataFrame(seasonal_hourly_rows).to_csv(
        cfg.reports_dir / "hourly_seasonal_profiles.csv", index=False
    )

    season_summary_rows = _rows_to_dicts(
        enriched_time.groupBy("season", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("record_count"),
            F.round(F.sum("kwh_hh"), 2).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
        )
        .orderBy("season", "tariff_type")
    )
    pd.DataFrame(season_summary_rows).to_csv(
        cfg.reports_dir / "seasonal_summary.csv", index=False
    )

    return {
        "daily_parquet_path": str(daily_parquet),
        "daily_row_count": daily_df.count(),
        "seasonal_summary": season_summary_rows,
        "hourly_seasonal_row_count": len(seasonal_hourly_rows),
    }


def compute_2013_tariff_elasticity(
    consumption_df: DataFrame,
    tariffs_df: DataFrame,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Compare 2013 ToU vs Std meters across identical Low/Normal/High tariff windows."""
    cfg = config or get_phase3_config()

    cons_2013 = consumption_df.filter(F.col("year") == 2013)
    joined_2013 = cons_2013.join(
        F.broadcast(tariffs_df),
        cons_2013["measured_at"] == tariffs_df["tariff_datetime"],
        how="inner",
    )

    comparison_df = (
        joined_2013.withColumn("season", _season_expr("month"))
        .groupBy("tariff_period", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("record_count"),
            F.countDistinct("lcl_id").alias("distinct_meters"),
            F.round(F.sum("kwh_hh"), 2).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
            F.round(F.stddev_pop("kwh_hh"), 6).alias("stddev_kwh"),
        )
        .orderBy("tariff_period", "tariff_type")
    )
    comp_rows = _rows_to_dicts(comparison_df)
    pd.DataFrame(comp_rows).to_csv(
        cfg.reports_dir / "tou_vs_std_2013_elasticity.csv", index=False
    )

    # Quantify ToU relative difference vs Std per tariff period
    by_period: dict[str, dict[str, float]] = {}
    for row in comp_rows:
        by_period.setdefault(row["tariff_period"], {})[row["tariff_type"]] = float(row["mean_kwh"])

    elasticity_deltas: list[dict[str, Any]] = []
    for period, vals in sorted(by_period.items()):
        std_mean = vals.get("Std")
        tou_mean = vals.get("ToU")
        pct_diff = (
            round((tou_mean - std_mean) / std_mean * 100.0, 2)
            if std_mean and tou_mean is not None
            else None
        )
        elasticity_deltas.append(
            {
                "tariff_period": period,
                "std_mean_kwh": std_mean,
                "tou_mean_kwh": tou_mean,
                "tou_vs_std_pct_diff": pct_diff,
            }
        )

    return {
        "comparison_rows": comp_rows,
        "tou_vs_std_pct_deltas": elasticity_deltas,
        "acorn_note": (
            "Les attributs Acorn et Acorn_grouped sont absents des 168 CSV sources ; "
            "la segmentation repose sur les niveaux de consommation (quartiles) et le type tarifaire (Std/ToU)."
        ),
    }


def run_advanced_energy_analytics(
    spark: SparkSession,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Run all Phase 3 descriptive, meter-level, temporal, and tariff elasticity analyses."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    consumption_df = spark.read.parquet(str(cfg.parquet_consumption_dir))
    tariffs_df = spark.read.parquet(str(cfg.parquet_tariffs_dir))

    _, meter_info = compute_meter_profiles(consumption_df, config=cfg)
    temporal_info = compute_temporal_and_seasonal_analytics(consumption_df, config=cfg)
    elasticity_info = compute_2013_tariff_elasticity(consumption_df, tariffs_df, config=cfg)

    summary = {
        "meter_profiles_summary": meter_info,
        "temporal_and_seasonal": temporal_info,
        "tariff_elasticity_2013": elasticity_info,
    }
    save_json(summary, cfg.reports_dir / "advanced_energy_summary.json")
    logger.info(
        "Advanced energy analytics complete: %d meters profiled, %d daily records",
        meter_info["meter_count"],
        temporal_info["daily_row_count"],
    )
    return summary
