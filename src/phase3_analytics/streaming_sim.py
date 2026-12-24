"""Simulated real-time electricity stream processing via Spark Structured Streaming (F11)."""

from __future__ import annotations

from datetime import datetime, timezone
import shutil
from typing import Any

import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.schemas import build_curated_consumption_schema
from src.spark_processing.spark_session import ensure_pyspark_on_path

from .config import Phase3Config, get_phase3_config

ensure_pyspark_on_path()

from pyspark.sql import SparkSession, functions as F  # noqa: E402

logger = get_logger("energypulse.phase3.streaming")


def prepare_replay_batches(
    spark: SparkSession,
    config: Phase3Config | None = None,
    replay_date: str = "2013-01-15",
    max_meters: int = 120,
) -> dict[str, Any]:
    """Slice one historical day from consumption_parquet into sequential micro-batch CSV files."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    if cfg.streaming_input_dir.exists():
        shutil.rmtree(cfg.streaming_input_dir)
    cfg.streaming_input_dir.mkdir(parents=True, exist_ok=True)

    cons_df = spark.read.parquet(str(cfg.parquet_consumption_dir))
    day_df = (
        cons_df.filter(
            (F.col("year") == int(replay_date[:4]))
            & (F.col("month") == int(replay_date[5:7]))
            & (F.to_date("measured_at") == F.lit(replay_date))
        )
        .select("lcl_id", "tariff_type", "measured_at", "kwh_hh")
    )

    sample_meters = [
        r["lcl_id"]
        for r in day_df.select("lcl_id").distinct().orderBy("lcl_id").limit(max_meters).collect()
    ]
    sliced = day_df.filter(F.col("lcl_id").isin(sample_meters)).orderBy("measured_at", "lcl_id")
    pdf = pd.DataFrame([r.asDict() for r in sliced.collect()])
    pdf["measured_at"] = pd.to_datetime(pdf["measured_at"]).dt.strftime("%Y-%m-%d %H:%M:%S")

    # Group into 2-hour micro-batches (12 sequential files covering 24h)
    pdf["batch_id"] = pd.to_datetime(pdf["measured_at"]).dt.hour // 2
    batch_files: list[str] = []
    for batch_idx, grp in pdf.groupby("batch_id", sort=True):
        out_file = cfg.streaming_input_dir / f"replay_batch_{int(batch_idx):02d}.csv"
        grp[["lcl_id", "tariff_type", "measured_at", "kwh_hh"]].to_csv(out_file, index=False)
        batch_files.append(out_file.name)

    logger.info(
        "Prepared %d streaming replay CSV micro-batches (%d total rows, %d meters) for %s",
        len(batch_files),
        len(pdf),
        len(sample_meters),
        replay_date,
    )
    return {
        "replay_date": replay_date,
        "meter_count": len(sample_meters),
        "total_replay_rows": int(len(pdf)),
        "batch_count": len(batch_files),
        "batch_files": batch_files,
        "input_dir": str(cfg.streaming_input_dir),
    }


def run_streaming_simulation(
    spark: SparkSession,
    config: Phase3Config | None = None,
    replay_date: str = "2013-01-15",
    max_meters: int = 120,
    max_files_per_trigger: int = 1,
) -> dict[str, Any]:
    """Run Spark Structured Streaming micro-batch ingestion with 1-hour windowed aggregations."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    prep_info = prepare_replay_batches(
        spark, config=cfg, replay_date=replay_date, max_meters=max_meters
    )

    # Clean previous checkpoint and output for deterministic replay
    for folder in (cfg.streaming_checkpoint_dir, cfg.streaming_output_dir):
        if folder.exists():
            shutil.rmtree(folder)
        folder.mkdir(parents=True, exist_ok=True)

    stream_schema = build_curated_consumption_schema(include_partition_cols=False)

    raw_stream = (
        spark.readStream.format("csv")
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .option("maxFilesPerTrigger", str(max_files_per_trigger))
        .schema(stream_schema)
        .load(str(cfg.streaming_input_dir))
    )

    valid_stream = raw_stream.filter(
        F.col("lcl_id").isNotNull() & F.col("measured_at").isNotNull() & F.col("kwh_hh").isNotNull()
    )

    windowed_agg = (
        valid_stream.withWatermark("measured_at", "30 minutes")
        .groupBy(
            F.window("measured_at", "1 hour"),
            F.col("tariff_type"),
        )
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.round(F.sum("kwh_hh"), 4).alias("total_kwh"),
            F.round(F.avg("kwh_hh"), 6).alias("mean_kwh"),
            F.round(F.max("kwh_hh"), 4).alias("max_kwh"),
            F.sum(
                F.when(F.col("kwh_hh") >= cfg.streaming_high_alert_kwh, 1).otherwise(0)
            ).alias("high_usage_alerts"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "tariff_type",
            "event_count",
            "total_kwh",
            "mean_kwh",
            "max_kwh",
            "high_usage_alerts",
        )
    )

    # Use complete/update-safe memory sink for micro-batch windowed aggregation, then persist Parquet
    query = (
        windowed_agg.writeStream.outputMode("complete")
        .format("memory")
        .queryName("energypulse_stream_windows")
        .option("checkpointLocation", str(cfg.streaming_checkpoint_dir))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    progress_history = [
        {
            "batchId": p.get("batchId"),
            "numInputRows": p.get("numInputRows"),
            "inputRowsPerSecond": p.get("inputRowsPerSecond"),
            "processedRowsPerSecond": p.get("processedRowsPerSecond"),
        }
        for p in query.recentProgress
    ]

    window_df = spark.sql(
        """
        SELECT *
        FROM energypulse_stream_windows
        ORDER BY window_start, tariff_type
        """
    )
    window_df.coalesce(1).write.mode("overwrite").parquet(
        str(cfg.streaming_output_dir / "windowed_aggregates.parquet")
    )

    window_records = []
    for r in window_df.collect():
        d = r.asDict()
        d["window_start"] = d["window_start"].isoformat() if d["window_start"] else None
        d["window_end"] = d["window_end"].isoformat() if d["window_end"] else None
        window_records.append(d)

    pd.DataFrame(window_records).to_csv(
        cfg.reports_dir / "streaming_windowed_results.csv", index=False
    )

    total_events = sum(int(r["event_count"]) for r in window_records)
    total_alerts = sum(int(r["high_usage_alerts"]) for r in window_records)
    total_kwh = round(sum(float(r["total_kwh"] or 0.0) for r in window_records), 4)

    result = {
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "replay_setup": prep_info,
        "trigger_mode": f"availableNow (maxFilesPerTrigger={max_files_per_trigger})",
        "batches_executed": len(progress_history),
        "total_events_processed": total_events,
        "total_streaming_kwh": total_kwh,
        "high_usage_alert_threshold_kwh": cfg.streaming_high_alert_kwh,
        "total_high_usage_alerts": total_alerts,
        "window_count": len(window_records),
        "batch_progress": progress_history,
        "sample_windows": window_records[:10],
        "output_parquet_path": str(cfg.streaming_output_dir / "windowed_aggregates.parquet"),
    }
    save_json(result, cfg.reports_dir / "streaming_results.json")
    logger.info(
        "Structured Streaming replay complete: %d batches, %d events, %d windows, %d alerts",
        len(progress_history),
        total_events,
        len(window_records),
        total_alerts,
    )
    return result
