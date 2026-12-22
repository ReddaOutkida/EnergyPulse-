"""Spark SQL analytical queries and Phase 2 exploratory visualizations."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.data_ingestion.utils import get_logger, save_json

from .config import SparkProcessingConfig, get_spark_config
from .spark_session import ensure_pyspark_on_path

ensure_pyspark_on_path()

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql.types import IntegerType, StringType, StructField, StructType  # noqa: E402

from .schemas import build_curated_consumption_schema  # noqa: E402

logger = get_logger("energypulse.spark_analytics")


def _df_to_records(spark_df: DataFrame) -> list[dict[str, Any]]:
    """Collect a small aggregated Spark DataFrame into JSON-safe Python dicts."""
    records: list[dict[str, Any]] = []
    for row in spark_df.collect():
        clean_row: dict[str, Any] = {}
        for k, v in row.asDict(recursive=True).items():
            if hasattr(v, "isoformat"):
                clean_row[k] = v.isoformat()
            elif isinstance(v, Decimal):
                clean_row[k] = float(v)
            elif hasattr(v, "item"):
                clean_row[k] = v.item()
            else:
                clean_row[k] = v
        records.append(clean_row)
    return records


def register_sql_views(
    spark: SparkSession,
    consumption_df: DataFrame,
    tariffs_df: DataFrame,
    tou_2013_enriched_df: DataFrame,
) -> None:
    """Register temporary Spark SQL views for Phase 2 analytical queries."""
    consumption_df.createOrReplaceTempView("consumption")
    tariffs_df.createOrReplaceTempView("tariffs_2013")
    tou_2013_enriched_df.createOrReplaceTempView("tou_2013_enriched")
    logger.info("Registered Spark SQL views: consumption, tariffs_2013, tou_2013_enriched")


def execute_spark_sql_queries(spark: SparkSession) -> dict[str, Any]:
    """Execute core Phase 2 Spark SQL queries against curated Parquet views."""
    global_kpis_df = spark.sql(
        """
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            MIN(measured_at) AS min_measured_at,
            MAX(measured_at) AS max_measured_at,
            COUNT(kwh_hh) AS valid_kwh_records,
            SUM(CASE WHEN kwh_hh IS NULL THEN 1 ELSE 0 END) AS null_kwh_records,
            SUM(CASE WHEN kwh_hh = 0.0 THEN 1 ELSE 0 END) AS zero_kwh_records,
            ROUND(SUM(kwh_hh), 4) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            ROUND(STDDEV_POP(kwh_hh), 6) AS stddev_kwh,
            MIN(kwh_hh) AS min_kwh,
            ROUND(MAX(kwh_hh), 6) AS max_kwh
        FROM consumption
        """
    )

    quantiles_df = spark.sql(
        """
        SELECT
            percentile_approx(kwh_hh, array(0.25, 0.50, 0.75, 0.95, 0.99), 10000) AS approx_quantiles
        FROM consumption
        WHERE kwh_hh IS NOT NULL
        """
    )

    yearly_df = spark.sql(
        """
        SELECT
            year,
            COUNT(*) AS record_count,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            COUNT(kwh_hh) AS valid_kwh_count,
            SUM(CASE WHEN kwh_hh = 0.0 THEN 1 ELSE 0 END) AS zero_kwh_count,
            SUM(CASE WHEN kwh_hh IS NULL THEN 1 ELSE 0 END) AS null_kwh_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh
        FROM consumption
        GROUP BY year
        ORDER BY year
        """
    )

    monthly_df = spark.sql(
        """
        SELECT
            year,
            month,
            COUNT(*) AS record_count,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            SUM(CASE WHEN kwh_hh = 0.0 THEN 1 ELSE 0 END) AS zero_kwh_count,
            SUM(CASE WHEN kwh_hh IS NULL THEN 1 ELSE 0 END) AS null_kwh_count
        FROM consumption
        GROUP BY year, month
        ORDER BY year, month
        """
    )

    std_vs_tou_overall_df = spark.sql(
        """
        SELECT
            tariff_type,
            COUNT(*) AS record_count,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            COUNT(kwh_hh) AS valid_kwh_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            ROUND(STDDEV_POP(kwh_hh), 6) AS stddev_kwh
        FROM consumption
        GROUP BY tariff_type
        ORDER BY tariff_type
        """
    )

    std_vs_tou_2013_df = spark.sql(
        """
        SELECT
            tariff_type,
            COUNT(*) AS record_count,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            COUNT(kwh_hh) AS valid_kwh_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            ROUND(STDDEV_POP(kwh_hh), 6) AS stddev_kwh
        FROM consumption
        WHERE year = 2013
        GROUP BY tariff_type
        ORDER BY tariff_type
        """
    )

    tou_2013_period_df = spark.sql(
        """
        SELECT
            COALESCE(tariff_period, 'UNMATCHED') AS tariff_period,
            COUNT(*) AS record_count,
            COUNT(DISTINCT lcl_id) AS distinct_meters,
            COUNT(kwh_hh) AS valid_kwh_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            ROUND(STDDEV_POP(kwh_hh), 6) AS stddev_kwh,
            ROUND(
                SUM(kwh_hh) * 100.0 / SUM(SUM(kwh_hh)) OVER (),
                4
            ) AS pct_of_2013_tou_kwh
        FROM tou_2013_enriched
        GROUP BY COALESCE(tariff_period, 'UNMATCHED')
        ORDER BY mean_kwh DESC
        """
    )

    tou_2013_hourly_df = spark.sql(
        """
        SELECT
            HOUR(measured_at) AS hour_of_day,
            COALESCE(tariff_period, 'UNMATCHED') AS tariff_period,
            COUNT(*) AS record_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh
        FROM tou_2013_enriched
        GROUP BY HOUR(measured_at), COALESCE(tariff_period, 'UNMATCHED')
        ORDER BY hour_of_day, tariff_period
        """
    )

    weekday_vs_weekend_df = spark.sql(
        """
        SELECT
            CASE
                WHEN DAYOFWEEK(measured_at) IN (1, 7) THEN 'Weekend'
                ELSE 'Weekday'
            END AS day_type,
            tariff_type,
            COUNT(*) AS record_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh
        FROM consumption
        GROUP BY
            CASE
                WHEN DAYOFWEEK(measured_at) IN (1, 7) THEN 'Weekend'
                ELSE 'Weekday'
            END,
            tariff_type
        ORDER BY tariff_type, day_type
        """
    )

    top_meters_df = spark.sql(
        """
        SELECT
            lcl_id,
            tariff_type,
            COUNT(*) AS record_count,
            ROUND(SUM(kwh_hh), 2) AS total_kwh,
            ROUND(AVG(kwh_hh), 6) AS mean_kwh,
            ROUND(MAX(kwh_hh), 4) AS max_kwh
        FROM consumption
        GROUP BY lcl_id, tariff_type
        ORDER BY total_kwh DESC
        LIMIT 10
        """
    )

    global_kpis = _df_to_records(global_kpis_df)[0]
    q_list = quantiles_df.collect()[0]["approx_quantiles"]
    global_kpis["approx_quantiles"] = {
        "q25": round(float(q_list[0]), 6) if q_list else None,
        "q50_median": round(float(q_list[1]), 6) if q_list else None,
        "q75": round(float(q_list[2]), 6) if q_list else None,
        "q95": round(float(q_list[3]), 6) if q_list else None,
        "q99": round(float(q_list[4]), 6) if q_list else None,
    }

    return {
        "global_kpis": global_kpis,
        "yearly_summary": _df_to_records(yearly_df),
        "monthly_summary": _df_to_records(monthly_df),
        "std_vs_tou_overall": _df_to_records(std_vs_tou_overall_df),
        "std_vs_tou_2013": _df_to_records(std_vs_tou_2013_df),
        "tou_2013_by_tariff_period": _df_to_records(tou_2013_period_df),
        "tou_2013_hourly_profile": _df_to_records(tou_2013_hourly_df),
        "weekday_vs_weekend": _df_to_records(weekday_vs_weekend_df),
        "top_10_meters": _df_to_records(top_meters_df),
    }


def _generate_phase2_figures(results: dict[str, Any], figures_dir: Path) -> list[str]:
    """Generate clean Matplotlib charts summarizing Phase 2 Spark SQL findings."""
    figures_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams["axes.grid"] = True
    plt.rcParams["grid.alpha"] = 0.3
    generated: list[str] = []

    monthly = pd.DataFrame(results["monthly_summary"])
    if not monthly.empty:
        monthly["ym"] = monthly["year"].astype(str) + "-" + monthly["month"].astype(str).str.zfill(2)
        fig, ax1 = plt.subplots(figsize=(11, 4.5))
        ax1.plot(monthly["ym"], monthly["total_kwh"] / 1e6, marker="o", color="#2a4c69", linewidth=2)
        ax1.set_title("Évolution mensuelle de la consommation totale (Spark SQL)")
        ax1.set_xlabel("Année-Mois")
        ax1.set_ylabel("Consommation totale (GWh)")
        ax1.tick_params(axis="x", rotation=45)
        fig.tight_layout()
        out1 = figures_dir / "monthly_consumption_trend.png"
        fig.savefig(out1, dpi=150)
        plt.close(fig)
        generated.append(str(out1))

    tou_periods = pd.DataFrame(results["tou_2013_by_tariff_period"]).dropna(
        subset=["mean_kwh", "total_kwh"]
    )
    if not tou_periods.empty:
        fig, axes = plt.subplots(1, 2, figsize=(10.5, 4.2))
        colors = {"Low": "#2e8b57", "Normal": "#2a4c69", "High": "#c0392b"}
        bar_colors = [colors.get(p, "#7f8c8d") for p in tou_periods["tariff_period"]]

        axes[0].bar(tou_periods["tariff_period"], tou_periods["mean_kwh"], color=bar_colors)
        axes[0].set_title("Consommation moyenne par période (ToU 2013)")
        axes[0].set_ylabel("Moyenne (kWh / 30 min)")

        axes[1].bar(
            tou_periods["tariff_period"],
            tou_periods["total_kwh"] / 1e6,
            color=bar_colors,
        )
        axes[1].set_title("Consommation totale par période (ToU 2013)")
        axes[1].set_ylabel("Total (GWh)")

        fig.tight_layout()
        out2 = figures_dir / "tou_2013_tariff_periods.png"
        fig.savefig(out2, dpi=150)
        plt.close(fig)
        generated.append(str(out2))

    hourly = pd.DataFrame(results["tou_2013_hourly_profile"]).dropna(
        subset=["mean_kwh", "total_kwh"]
    )
    if not hourly.empty:
        fig, ax = plt.subplots(figsize=(10, 4.5))
        colors = {"Low": "#2e8b57", "Normal": "#2a4c69", "High": "#c0392b"}
        for period, grp in hourly.groupby("tariff_period"):
            grp_sorted = grp.sort_values("hour_of_day")
            ax.plot(
                grp_sorted["hour_of_day"],
                grp_sorted["mean_kwh"],
                marker="o",
                linewidth=2,
                label=period,
                color=colors.get(period, "#7f8c8d"),
            )
        ax.set_title("Profil horaire moyen selon la période tarifaire (ToU 2013)")
        ax.set_xlabel("Heure de la journée")
        ax.set_ylabel("Consommation moyenne (kWh / 30 min)")
        ax.set_xticks(range(0, 24))
        ax.legend(title="Période tarifaire")
        fig.tight_layout()
        out3 = figures_dir / "tou_2013_hourly_profile.png"
        fig.savefig(out3, dpi=150)
        plt.close(fig)
        generated.append(str(out3))

    return generated


def run_spark_sql_analysis(
    spark: SparkSession,
    config: SparkProcessingConfig | None = None,
) -> dict[str, Any]:
    """Load curated Parquet datasets, run Spark SQL queries, and export results/figures."""
    cfg = config or get_spark_config()
    curated_schema = build_curated_consumption_schema(cfg, include_partition_cols=True)
    tou_enriched_schema = StructType(
        [
            *[f for f in curated_schema.fields if f.name not in ("year", "month")],
            StructField("tariff_period", StringType(), True),
            StructField("year", IntegerType(), False),
            StructField("month", IntegerType(), False),
        ]
    )
    consumption_df = spark.read.schema(curated_schema).parquet(str(cfg.parquet_consumption_dir))
    tariffs_df = spark.read.parquet(str(cfg.parquet_tariffs_dir))
    tou_2013_df = spark.read.schema(tou_enriched_schema).parquet(str(cfg.parquet_tou_2013_enriched_dir))

    register_sql_views(spark, consumption_df, tariffs_df, tou_2013_df)
    results = execute_spark_sql_queries(spark)

    cfg.phase2_reports_dir.mkdir(parents=True, exist_ok=True)
    save_json(results, cfg.phase2_reports_dir / "spark_sql_results.json")

    csv_exports = {
        "yearly_consumption_summary.csv": results["yearly_summary"],
        "monthly_consumption_summary.csv": results["monthly_summary"],
        "std_vs_tou_overall.csv": results["std_vs_tou_overall"],
        "std_vs_tou_2013.csv": results["std_vs_tou_2013"],
        "tou_2013_by_tariff_period.csv": results["tou_2013_by_tariff_period"],
        "tou_2013_hourly_profile.csv": results["tou_2013_hourly_profile"],
        "weekday_vs_weekend.csv": results["weekday_vs_weekend"],
        "top_10_meters.csv": results["top_10_meters"],
    }
    for filename, rows in csv_exports.items():
        pd.DataFrame(rows).to_csv(cfg.phase2_reports_dir / filename, index=False)

    figures = _generate_phase2_figures(results, cfg.phase2_figures_dir)
    results["generated_figures"] = figures
    save_json(results, cfg.phase2_reports_dir / "spark_sql_results.json")

    logger.info(
        "Spark SQL analysis complete: %s total deduplicated rows, %d distinct meters, %d figures",
        results["global_kpis"]["total_records"],
        results["global_kpis"]["distinct_meters"],
        len(figures),
    )
    return results
