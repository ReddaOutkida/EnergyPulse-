"""Graph analytics of smart-meter behavioral similarity using Spark GraphFrames."""

from __future__ import annotations

import math
from pathlib import Path
import sys
from typing import Any

import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.spark_session import (
    ensure_pyspark_on_path,
    stop_spark_session,
)

from .config import Phase3Config, get_phase3_config

ensure_pyspark_on_path()

from pyspark.sql import SparkSession, functions as F  # noqa: E402

logger = get_logger("energypulse.phase3.graph_analytics")


def resolve_graphframes_jar() -> Path:
    """Locate the local Spark 3.5 / Scala 2.12 GraphFrames JAR."""
    ivy_cache = Path.home() / ".ivy2" / "cache" / "graphframes"
    if ivy_cache.exists():
        matches = sorted(ivy_cache.rglob("graphframes-*-spark3.5-s_2.12.jar"))
        if matches:
            return matches[-1]
    raise FileNotFoundError(
        "GraphFrames JAR for Spark 3.5 / Scala 2.12 not found in ~/.ivy2/cache/graphframes."
    )


def create_graphframes_spark_session(
    config: Phase3Config | None = None,
    shuffle_partitions: int = 64,
) -> SparkSession:
    """Create a SparkSession configured with the local GraphFrames JAR and checkpoint dir."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()
    gf_jar = resolve_graphframes_jar()

    if str(gf_jar) not in sys.path:
        sys.path.insert(0, str(gf_jar))

    spark_cfg = cfg.to_spark_config(driver_memory="2g", shuffle_partitions=shuffle_partitions)
    spark_cfg.spark_local_dir.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("EnergyPulse-Phase3-Pipeline")
        .master(spark_cfg.master)
        .config("spark.driver.memory", spark_cfg.driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.jars", str(gf_jar))
        .config("spark.sql.shuffle.partitions", str(spark_cfg.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.local.dir", str(spark_cfg.spark_local_dir))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(cfg.spark_checkpoint_dir))
    return spark


def _cosine_similarity(vec_a: list[float], vec_b: list[float]) -> float:
    """Compute cosine similarity between two 24-hour normalized load profile vectors."""
    dot = sum(a * b for a, b in zip(vec_a, vec_b))
    norm_a = math.sqrt(sum(a * a for a in vec_a))
    norm_b = math.sqrt(sum(b * b for b in vec_b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def build_and_analyze_meter_graph(
    spark: SparkSession,
    config: Phase3Config | None = None,
) -> dict[str, Any]:
    """Construct a behavioral similarity graph across representative meters and run GraphFrames."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    from graphframes import GraphFrame  # noqa: PLC0415

    clusters_df = spark.read.parquet(str(cfg.phase3_data_dir / "meter_clusters_mllib.parquet"))
    half_n = cfg.graph_max_meters // 2

    tou_sample = (
        clusters_df.filter(F.col("tariff_type") == "ToU")
        .orderBy(F.col("valid_kwh_count").desc(), F.col("lcl_id").asc())
        .limit(half_n)
    )
    std_sample = (
        clusters_df.filter(F.col("tariff_type") == "Std")
        .orderBy(F.col("valid_kwh_count").desc(), F.col("lcl_id").asc())
        .limit(cfg.graph_max_meters - half_n)
    )
    sample_rows = tou_sample.unionByName(std_sample).collect()

    hour_cols = [f"h_{h:02d}" for h in range(24)]
    vectors: dict[str, list[float]] = {}
    vertices_data: list[tuple[str, str, int, float, float, int]] = []

    for row in sample_rows:
        d = row.asDict()
        vec = [float(d[c]) for c in hour_cols]
        peak_hour = max(range(24), key=lambda h: vec[h])
        mid = str(d["lcl_id"])
        vectors[mid] = vec
        vertices_data.append(
            (
                mid,
                str(d["tariff_type"]),
                int(d["cluster_id"]),
                round(float(d["mean_kwh"]), 4),
                round(float(d["cv_variability"]), 4),
                int(peak_hour),
            )
        )

    # Build sparse top-K similarity edges (cosine similarity >= threshold)
    meter_ids = sorted(vectors.keys())
    edge_pairs: set[tuple[str, str, float]] = set()
    for mid in meter_ids:
        sims: list[tuple[str, float]] = []
        v1 = vectors[mid]
        for other in meter_ids:
            if other == mid:
                continue
            sim = _cosine_similarity(v1, vectors[other])
            if sim >= cfg.graph_similarity_threshold:
                sims.append((other, sim))
        sims.sort(key=lambda item: item[1], reverse=True)
        for other, sim in sims[: cfg.graph_top_k_neighbors]:
            edge_pairs.add((mid, other, round(sim, 5)))
            edge_pairs.add((other, mid, round(sim, 5)))

    edges_data = [(src, dst, sim, "similar_load_profile") for src, dst, sim in sorted(edge_pairs)]

    vertices_df = spark.createDataFrame(
        vertices_data,
        ["id", "tariff_type", "cluster_id", "mean_kwh", "cv_variability", "peak_hour"],
    )
    edges_df = spark.createDataFrame(
        edges_data,
        ["src", "dst", "similarity", "relationship"],
    )

    graph = GraphFrame(vertices_df, edges_df)

    degrees_df = graph.degrees
    pr_result = graph.pageRank(resetProbability=0.15, maxIter=10)
    cc_df = graph.connectedComponents(algorithm="graphx")
    lpa_df = graph.labelPropagation(maxIter=5)

    # Motif finding: cross-tariff behavioral matches (Std <-> ToU)
    cross_tariff_motifs = graph.find("(a)-[e]->(b)").filter(
        (F.col("a.tariff_type") != F.col("b.tariff_type"))
        & (F.col("a.id") < F.col("b.id"))
    )
    cross_tariff_count = cross_tariff_motifs.count()

    nodes_enriched = (
        pr_result.vertices.select(
            "id",
            "tariff_type",
            "cluster_id",
            "mean_kwh",
            "cv_variability",
            "peak_hour",
            F.round("pagerank", 5).alias("pagerank"),
        )
        .join(degrees_df, on="id", how="left")
        .join(cc_df.select("id", F.col("component").alias("connected_component")), on="id", how="left")
        .join(lpa_df.select("id", F.col("label").alias("lpa_community")), on="id", how="left")
        .na.fill({"degree": 0})
    )

    nodes_parquet = cfg.phase3_data_dir / "graph_nodes.parquet"
    edges_parquet = cfg.phase3_data_dir / "graph_edges.parquet"
    nodes_enriched.coalesce(1).write.mode("overwrite").parquet(str(nodes_parquet))
    edges_df.coalesce(1).write.mode("overwrite").parquet(str(edges_parquet))

    top_central = [
        r.asDict()
        for r in nodes_enriched.orderBy(F.col("pagerank").desc()).limit(15).collect()
    ]
    pd.DataFrame(top_central).to_csv(cfg.reports_dir / "graph_top_pagerank_meters.csv", index=False)

    community_counts = [
        r.asDict()
        for r in nodes_enriched.groupBy("lpa_community")
        .agg(
            F.count(F.lit(1)).alias("node_count"),
            F.sum(F.when(F.col("tariff_type") == "ToU", 1).otherwise(0)).alias("tou_nodes"),
            F.round(F.avg("mean_kwh"), 4).alias("avg_mean_kwh"),
        )
        .orderBy(F.col("node_count").desc())
        .collect()
    ]

    vertex_count = vertices_df.count()
    edge_count = edges_df.count()
    component_count = cc_df.select("component").distinct().count()

    summary = {
        "engine": "GraphFrames 0.8.3 (Spark 3.5 / Scala 2.12, backed by GraphX)",
        "vertex_count": int(vertex_count),
        "directed_edge_count": int(edge_count),
        "undirected_pair_count": int(edge_count // 2),
        "similarity_threshold": cfg.graph_similarity_threshold,
        "connected_components_count": int(component_count),
        "lpa_communities_count": len(community_counts),
        "cross_tariff_std_tou_pairs": int(cross_tariff_count),
        "top_10_pagerank_meters": top_central[:10],
        "community_summary": community_counts[:10],
        "nodes_parquet_path": str(nodes_parquet),
        "edges_parquet_path": str(edges_parquet),
    }
    save_json(summary, cfg.reports_dir / "graph_summary.json")
    logger.info(
        "GraphFrames analysis complete: %d vertices, %d directed edges, %d components, %d LPA communities",
        vertex_count,
        edge_count,
        component_count,
        len(community_counts),
    )
    return summary


def run_graph_analytics(config: Phase3Config | None = None) -> dict[str, Any]:
    """Run GraphFrames analytics inside an isolated SparkSession and stop cleanly."""
    cfg = config or get_phase3_config()
    spark = create_graphframes_spark_session(cfg)
    try:
        return build_and_analyze_meter_graph(spark, config=cfg)
    finally:
        stop_spark_session(spark, cleanup_local_dir=True)
