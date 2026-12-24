"""Hourly electricity consumption forecasting with Spark MLlib (F10)."""

from __future__ import annotations

import math
from typing import Any

import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.spark_session import ensure_pyspark_on_path

from .config import Phase3Config, get_phase3_config

ensure_pyspark_on_path()

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import StringIndexer, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

logger = get_logger("energypulse.phase3.forecasting")


def build_hourly_forecast_dataset(
    consumption_df: DataFrame,
    config: Phase3Config | None = None,
) -> DataFrame:
    """Aggregate 30-min readings into hourly series with strictly causal lag/rolling features."""
    _ = config or get_phase3_config()

    hourly = (
        consumption_df.filter(F.col("kwh_hh").isNotNull())
        .withColumn("measure_hour", F.date_trunc("hour", F.col("measured_at")))
        .groupBy("measure_hour", "tariff_type")
        .agg(
            F.count(F.lit(1)).alias("reading_count"),
            F.countDistinct("lcl_id").alias("active_meters"),
            F.round(F.sum("kwh_hh"), 4).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
        )
    )

    w = Window.partitionBy("tariff_type").orderBy("measure_hour")
    w_roll24 = w.rowsBetween(-24, -1)

    featured = (
        hourly.withColumn("hour_of_day", F.hour("measure_hour"))
        .withColumn("day_of_week", F.dayofweek("measure_hour"))
        .withColumn("month", F.month("measure_hour"))
        .withColumn(
            "is_weekend",
            F.when(F.dayofweek("measure_hour").isin(1, 7), F.lit(1.0)).otherwise(F.lit(0.0)),
        )
        .withColumn("sin_hour", F.sin(F.col("hour_of_day") * (2.0 * math.pi / 24.0)))
        .withColumn("cos_hour", F.cos(F.col("hour_of_day") * (2.0 * math.pi / 24.0)))
        .withColumn("lag_1h", F.lag("mean_kwh", 1).over(w))
        .withColumn("lag_2h", F.lag("mean_kwh", 2).over(w))
        .withColumn("lag_24h", F.lag("mean_kwh", 24).over(w))
        .withColumn("lag_168h", F.lag("mean_kwh", 168).over(w))
        .withColumn("rolling_mean_24h", F.avg("mean_kwh").over(w_roll24))
        .filter(
            F.col("lag_1h").isNotNull()
            & F.col("lag_2h").isNotNull()
            & F.col("lag_24h").isNotNull()
            & F.col("lag_168h").isNotNull()
            & F.col("rolling_mean_24h").isNotNull()
            & (F.col("active_meters") >= 50)
        )
    )
    return featured


def train_and_evaluate_forecasters(
    featured_df: DataFrame,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Train RandomForestRegressor and GBTRegressor using chronological split and save best model."""
    cfg = config or get_phase3_config()

    split_ts = F.to_timestamp(F.lit(cfg.forecast_split_date))
    train_df = featured_df.filter(F.col("measure_hour") < split_ts).cache()
    test_df = featured_df.filter(F.col("measure_hour") >= split_ts).cache()

    train_count = train_df.count()
    test_count = test_df.count()
    if train_count == 0 or test_count == 0:
        raise RuntimeError(
            f"Chronological forecast split produced empty partition: train={train_count}, test={test_count}"
        )

    tariff_indexer = StringIndexer(
        inputCol="tariff_type",
        outputCol="tariff_idx",
        handleInvalid="keep",
    )
    feature_cols = [
        "tariff_idx",
        "hour_of_day",
        "day_of_week",
        "month",
        "is_weekend",
        "sin_hour",
        "cos_hour",
        "active_meters",
        "lag_1h",
        "lag_2h",
        "lag_24h",
        "lag_168h",
        "rolling_mean_24h",
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

    candidates = {
        "RandomForestRegressor": RandomForestRegressor(
            featuresCol="features",
            labelCol="mean_kwh",
            predictionCol="prediction",
            numTrees=60,
            maxDepth=8,
            seed=42,
        ),
        "GBTRegressor": GBTRegressor(
            featuresCol="features",
            labelCol="mean_kwh",
            predictionCol="prediction",
            maxIter=60,
            maxDepth=6,
            stepSize=0.08,
            seed=42,
        ),
    }

    eval_rmse = RegressionEvaluator(
        labelCol="mean_kwh", predictionCol="prediction", metricName="rmse"
    )
    eval_mae = RegressionEvaluator(
        labelCol="mean_kwh", predictionCol="prediction", metricName="mae"
    )
    eval_r2 = RegressionEvaluator(
        labelCol="mean_kwh", predictionCol="prediction", metricName="r2"
    )

    model_metrics: list[dict[str, Any]] = []
    best_name = ""
    best_rmse = float("inf")
    best_model = None
    best_preds_df = None

    for name, regressor in candidates.items():
        pipe = Pipeline(stages=[tariff_indexer, assembler, regressor])
        fitted = pipe.fit(train_df)
        preds = fitted.transform(test_df)

        rmse = float(eval_rmse.evaluate(preds))
        mae = float(eval_mae.evaluate(preds))
        r2 = float(eval_r2.evaluate(preds))

        model_metrics.append(
            {
                "model_name": name,
                "rmse_kwh": round(rmse, 6),
                "mae_kwh": round(mae, 6),
                "r2_score": round(r2, 5),
            }
        )
        logger.info("Model %s -> RMSE=%.6f, MAE=%.6f, R2=%.5f", name, rmse, mae, r2)

        if rmse < best_rmse:
            best_rmse = rmse
            best_name = name
            best_model = fitted
            best_preds_df = preds

    # Save best model & export predictions
    model_path = cfg.mllib_models_dir / "best_consumption_forecaster"
    best_model.write().overwrite().save(str(model_path))

    pred_rows = []
    for r in (
        best_preds_df.select(
            "measure_hour",
            "tariff_type",
            "active_meters",
            "mean_kwh",
            F.round("prediction", 6).alias("predicted_mean_kwh"),
            "total_kwh",
            F.round(F.col("prediction") * F.col("reading_count"), 2).alias("predicted_total_kwh"),
        )
        .orderBy("measure_hour", "tariff_type")
        .collect()
    ):
        d = r.asDict()
        d["measure_hour"] = d["measure_hour"].isoformat() if d["measure_hour"] else None
        pred_rows.append(d)

    pred_csv = cfg.reports_dir / "forecast_test_predictions.csv"
    pd.DataFrame(pred_rows).to_csv(pred_csv, index=False)

    # Extract feature importances for tree model
    tree_stage = best_model.stages[-1]
    importances = [
        {"feature": col, "importance": round(float(imp), 5)}
        for col, imp in zip(feature_cols, tree_stage.featureImportances.toArray())
    ]
    importances.sort(key=lambda x: x["importance"], reverse=True)

    train_df.unpersist()
    test_df.unpersist()

    return {
        "target": "mean_kwh (hourly average per half-hour reading by tariff_type)",
        "split_date_utc": cfg.forecast_split_date,
        "train_rows": int(train_count),
        "test_rows": int(test_count),
        "models_compared": model_metrics,
        "best_model": best_name,
        "feature_importances": importances,
        "model_path": str(model_path),
        "predictions_csv_path": str(pred_csv),
    }


def run_consumption_forecasting(
    spark: SparkSession,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Build hourly features and train/evaluate Spark MLlib forecasting models."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    consumption_df = spark.read.parquet(str(cfg.parquet_consumption_dir))
    featured_df = build_hourly_forecast_dataset(consumption_df, config=cfg)
    result = train_and_evaluate_forecasters(featured_df, config=cfg)
    save_json(result, cfg.reports_dir / "forecasting_summary.json")
    return result
