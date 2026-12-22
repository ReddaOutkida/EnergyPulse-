"""Spark RDD transformations and actions on a representative consumption slice."""

from __future__ import annotations

from typing import Any

from src.data_ingestion.utils import get_logger

from .spark_session import ensure_pyspark_on_path

ensure_pyspark_on_path()

from pyspark.sql import DataFrame, functions as F  # noqa: E402

logger = get_logger("energypulse.rdd_analytics")


def run_rdd_consumption_analysis(
    consumption_df: DataFrame,
    year: int = 2013,
    month: int = 1,
    max_meter_id: str = "MAC000030",
) -> dict[str, Any]:
    """Demonstrate core Spark RDD transformations and actions on a bounded slice.

    Covers:
    - RDD creation from a Spark DataFrame (``df.rdd``)
    - Transformations: ``map``, ``filter``, ``flatMap``
    - Pair-RDD operations: ``reduceByKey``, ``mapValues``
    - Actions: ``count``, ``take``, and ``collect`` on small aggregated outputs
    """
    sample_df = consumption_df.filter(
        (F.col("year") == year)
        & (F.col("month") == month)
        & (F.col("lcl_id") <= max_meter_id)
    ).select("lcl_id", "tariff_type", "measured_at", "kwh_hh")

    base_rdd = sample_df.rdd
    raw_rdd_count = base_rdd.count()

    # 1. map: project Row objects into lightweight Python tuples
    mapped_rdd = base_rdd.map(
        lambda row: (
            row["lcl_id"],
            row["tariff_type"],
            row["measured_at"].isoformat() if row["measured_at"] is not None else None,
            float(row["kwh_hh"]) if row["kwh_hh"] is not None else None,
        )
    )
    mapped_sample = mapped_rdd.take(5)

    # 2. filter: keep only non-null consumption measurements (preserving valid 0.0 kWh)
    valid_rdd = mapped_rdd.filter(lambda rec: rec[3] is not None and rec[3] >= 0.0)
    valid_rdd_count = valid_rdd.count()
    zero_rdd_count = valid_rdd.filter(lambda rec: rec[3] == 0.0).count()

    # 3. flatMap: expand each reading into multi-perspective analytical tags (meter & tariff)
    tagged_pairs_rdd = valid_rdd.flatMap(
        lambda rec: [
            (f"METER:{rec[0]}", (rec[3], 1)),
            (f"TARIFF:{rec[1]}", (rec[3], 1)),
        ]
    )
    tagged_count = tagged_pairs_rdd.count()
    tagged_sample = tagged_pairs_rdd.take(5)

    # 4. reduceByKey + mapValues: distributed aggregation -> total, count, and mean kWh
    reduced_tags_rdd = tagged_pairs_rdd.reduceByKey(
        lambda a, b: (a[0] + b[0], a[1] + b[1])
    )
    stats_tags_rdd = reduced_tags_rdd.mapValues(
        lambda agg: {
            "total_kwh": round(agg[0], 4),
            "measurement_count": int(agg[1]),
            "mean_kwh": round(agg[0] / agg[1], 6) if agg[1] else 0.0,
        }
    )

    # Collect ONLY small aggregated summary results
    all_aggregated = dict(stats_tags_rdd.collect())

    meter_summary = sorted(
        (
            {"lcl_id": key.removeprefix("METER:"), **vals}
            for key, vals in all_aggregated.items()
            if key.startswith("METER:")
        ),
        key=lambda item: item["total_kwh"],
        reverse=True,
    )
    tariff_summary = sorted(
        (
            {"tariff_type": key.removeprefix("TARIFF:"), **vals}
            for key, vals in all_aggregated.items()
            if key.startswith("TARIFF:")
        ),
        key=lambda item: item["total_kwh"],
        reverse=True,
    )

    # Dedicated meter-only pair RDD pipeline: (lcl_id, (kwh, 1)) -> reduceByKey -> mapValues
    meter_pairs_rdd = valid_rdd.map(lambda rec: (rec[0], (rec[3], 1)))
    meter_stats_rdd = (
        meter_pairs_rdd.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda agg: (round(agg[0], 4), int(agg[1]), round(agg[0] / agg[1], 6)))
    )
    distinct_meter_count = meter_stats_rdd.count()

    logger.info(
        "RDD analysis complete on %d-%02d (<= %s): raw=%d, valid=%d, meters=%d",
        year,
        month,
        max_meter_id,
        raw_rdd_count,
        valid_rdd_count,
        distinct_meter_count,
    )

    return {
        "slice_filter": {"year": year, "month": month, "max_meter_id": max_meter_id},
        "raw_rdd_count": int(raw_rdd_count),
        "valid_rdd_count": int(valid_rdd_count),
        "zero_rdd_count": int(zero_rdd_count),
        "tagged_flatmap_count": int(tagged_count),
        "distinct_meter_count": int(distinct_meter_count),
        "mapped_take_5": mapped_sample,
        "tagged_take_5": tagged_sample,
        "meter_summary": meter_summary,
        "tariff_summary": tariff_summary,
    }
