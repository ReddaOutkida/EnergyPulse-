"""Distributed anomaly detection using per-meter Z-scores and Spark MLlib KMeans (F09)."""

from __future__ import annotations

from typing import Any

import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.spark_session import ensure_pyspark_on_path

from .config import Phase3Config, get_phase3_config

ensure_pyspark_on_path()

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.clustering import KMeans  # noqa: E402
from pyspark.ml.evaluation import ClusteringEvaluator  # noqa: E402
from pyspark.ml.feature import StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

logger = get_logger("energypulse.phase3.anomaly_detection")


def detect_statistical_point_anomalies(
    consumption_df: DataFrame,
    meter_profiles_df: DataFrame,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Flag unusually high consumption readings using per-meter Z-scores (Spark DataFrames)."""
    cfg = config or get_phase3_config()

    baseline = meter_profiles_df.select(
        "lcl_id",
        F.col("mean_kwh").alias("meter_mean_kwh"),
        F.col("stddev_kwh").alias("meter_stddev_kwh"),
    ).filter(F.col("meter_stddev_kwh") > 0)

    scored = (
        consumption_df.filter(
            (F.col("kwh_hh").isNotNull()) & (F.col("kwh_hh") >= cfg.anomaly_min_kwh)
        )
        .join(F.broadcast(baseline), on="lcl_id", how="inner")
        .withColumn(
            "z_score",
            F.round((F.col("kwh_hh") - F.col("meter_mean_kwh")) / F.col("meter_stddev_kwh"), 3),
        )
        .filter(F.col("z_score") >= cfg.anomaly_zscore_threshold)
    )

    agg = scored.agg(
        F.count(F.lit(1)).alias("total_flagged_events"),
        F.countDistinct("lcl_id").alias("affected_meters_count"),
        F.round(F.max("z_score"), 3).alias("max_z_score"),
        F.round(F.max("kwh_hh"), 4).alias("max_flagged_kwh"),
    ).collect()[0]

    top_alerts_df = (
        scored.select(
            "lcl_id",
            "tariff_type",
            "measured_at",
            "kwh_hh",
            "meter_mean_kwh",
            "meter_stddev_kwh",
            "z_score",
            "year",
            "month",
        )
        .orderBy(F.col("z_score").desc(), F.col("kwh_hh").desc())
        .limit(500)
    )
    alerts_records = []
    for row in top_alerts_df.collect():
        d = row.asDict()
        d["measured_at"] = d["measured_at"].isoformat() if d["measured_at"] else None
        alerts_records.append(d)

    alerts_csv = cfg.reports_dir / "anomaly_alerts_top500.csv"
    pd.DataFrame(alerts_records).to_csv(alerts_csv, index=False)

    monthly_anomalies = [
        r.asDict()
        for r in scored.groupBy("year", "month")
        .agg(
            F.count(F.lit(1)).alias("anomaly_count"),
            F.countDistinct("lcl_id").alias("affected_meters"),
        )
        .orderBy("year", "month")
        .collect()
    ]
    pd.DataFrame(monthly_anomalies).to_csv(
        cfg.reports_dir / "anomalies_by_month.csv", index=False
    )

    return {
        "zscore_threshold": cfg.anomaly_zscore_threshold,
        "min_kwh_filter": cfg.anomaly_min_kwh,
        "total_flagged_events": int(agg["total_flagged_events"] or 0),
        "affected_meters_count": int(agg["affected_meters_count"] or 0),
        "max_z_score": float(agg["max_z_score"]) if agg["max_z_score"] is not None else 0.0,
        "max_flagged_kwh": float(agg["max_flagged_kwh"]) if agg["max_flagged_kwh"] is not None else 0.0,
        "top_10_alerts": alerts_records[:10],
        "alerts_csv_path": str(alerts_csv),
        "interpretation": (
            "Signal statistique à examiner (Z-score >= 4.0 et kwh_hh >= 1.5) ; "
            "ne constitue pas automatiquement une panne ou une fraude."
        ),
    }


def cluster_meter_load_profiles_mllib(
    consumption_df: DataFrame,
    meter_profiles_df: DataFrame,
    config: Phase3Config | None = None,
) -> tuple[DataFrame, dict[str, Any]]:
    """Cluster 24-hour normalized meter load shapes with Spark MLlib KMeans and rank outliers."""
    cfg = config or get_phase3_config()

    hourly_by_meter = (
        consumption_df.filter(F.col("kwh_hh").isNotNull())
        .withColumn("hour_of_day", F.hour("measured_at"))
        .groupBy("lcl_id", "hour_of_day")
        .agg(F.avg("kwh_hh").alias("hour_mean"))
    )

    meter_means = meter_profiles_df.select(
        "lcl_id",
        "tariff_type",
        "mean_kwh",
        "cv_variability",
        "total_kwh",
        "valid_kwh_count",
    ).filter((F.col("mean_kwh") > 0) & (F.col("valid_kwh_count") >= 48))

    normalized = hourly_by_meter.join(meter_means, on="lcl_id", how="inner").withColumn(
        "norm_ratio", F.col("hour_mean") / F.col("mean_kwh")
    )

    hour_cols = [f"h_{h:02d}" for h in range(24)]
    pivoted = normalized.groupBy("lcl_id").pivot("hour_of_day", list(range(24))).agg(
        F.first("norm_ratio")
    )
    for idx, col_name in enumerate(hour_cols):
        pivoted = pivoted.withColumnRenamed(str(idx), col_name)
    pivoted = pivoted.na.fill(1.0, subset=hour_cols)

    dataset = pivoted.join(meter_means, on="lcl_id", how="inner")

    assembler = VectorAssembler(inputCols=hour_cols, outputCol="raw_features")
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True,
    )
    kmeans = KMeans(
        featuresCol="features",
        predictionCol="cluster_id",
        k=cfg.kmeans_k,
        seed=42,
        maxIter=30,
    )

    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(dataset)
    clustered = model.transform(dataset)

    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster_id",
        metricName="silhouette",
    )
    silhouette = float(evaluator.evaluate(clustered))

    # Distance to assigned cluster centroid in scaled feature space (pure JVM expression)
    centers = [c.tolist() for c in model.stages[-1].clusterCenters()]
    arr_col = vector_to_array(F.col("features"))
    dist_expr = F.lit(0.0)
    for cid, center in enumerate(centers):
        sq_sum = F.lit(0.0)
        for i, val in enumerate(center):
            diff = arr_col[i] - F.lit(float(val))
            sq_sum = sq_sum + (diff * diff)
        dist_expr = F.when(F.col("cluster_id") == cid, F.sqrt(sq_sum)).otherwise(dist_expr)

    clustered_scored = clustered.withColumn(
        "centroid_distance",
        F.round(dist_expr, 4),
    ).drop("raw_features", "features")

    q95_dist = float(
        clustered_scored.selectExpr("percentile_approx(centroid_distance, 0.95) AS p95").collect()[0]["p95"]
    )
    clustered_flagged = clustered_scored.withColumn(
        "is_profile_outlier", F.col("centroid_distance") >= q95_dist
    )

    out_parquet = cfg.phase3_data_dir / "meter_clusters_mllib.parquet"
    clustered_flagged.coalesce(1).write.mode("overwrite").parquet(str(out_parquet))

    model_path = cfg.mllib_models_dir / "kmeans_meter_profiles"
    model.write().overwrite().save(str(model_path))

    cluster_stats = [
        r.asDict()
        for r in clustered_flagged.groupBy("cluster_id")
        .agg(
            F.count(F.lit(1)).alias("meter_count"),
            F.sum(F.when(F.col("tariff_type") == "ToU", 1).otherwise(0)).alias("tou_meters"),
            F.round(F.avg("mean_kwh"), 4).alias("avg_mean_kwh"),
            F.round(F.avg("cv_variability"), 4).alias("avg_cv"),
            F.round(F.avg("centroid_distance"), 4).alias("avg_centroid_distance"),
        )
        .orderBy("cluster_id")
        .collect()
    ]

    top_profile_outliers = [
        r.asDict()
        for r in clustered_flagged.select(
            "lcl_id",
            "tariff_type",
            "cluster_id",
            "mean_kwh",
            "cv_variability",
            "centroid_distance",
        )
        .orderBy(F.col("centroid_distance").desc())
        .limit(20)
        .collect()
    ]
    pd.DataFrame(top_profile_outliers).to_csv(
        cfg.reports_dir / "mllib_profile_outliers_top20.csv", index=False
    )

    return clustered_flagged, {
        "k": cfg.kmeans_k,
        "clustered_meter_count": clustered_flagged.count(),
        "silhouette_score": round(silhouette, 4),
        "p95_centroid_distance_threshold": round(q95_dist, 4),
        "profile_outlier_count": clustered_flagged.filter(F.col("is_profile_outlier")).count(),
        "cluster_summary": cluster_stats,
        "top_profile_outliers": top_profile_outliers[:10],
        "model_path": str(model_path),
        "clusters_parquet_path": str(out_parquet),
    }


def run_anomaly_detection(
    spark: SparkSession,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Execute both statistical Z-score and MLlib KMeans anomaly detection."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    consumption_df = spark.read.parquet(str(cfg.parquet_consumption_dir))
    meter_profiles_df = spark.read.parquet(str(cfg.phase3_data_dir / "meter_profiles.parquet"))

    stat_summary = detect_statistical_point_anomalies(
        consumption_df, meter_profiles_df, config=cfg
    )
    _, mllib_summary = cluster_meter_load_profiles_mllib(
        consumption_df, meter_profiles_df, config=cfg
    )

    result = {
        "statistical_point_anomalies": stat_summary,
        "mllib_kmeans_clustering": mllib_summary,
    }
    save_json(result, cfg.reports_dir / "anomaly_detection_summary.json")
    logger.info(
        "Anomaly detection complete: %d statistical alerts, KMeans silhouette=%.4f",
        stat_summary["total_flagged_events"],
        mllib_summary["silhouette_score"],
    )
    return result
