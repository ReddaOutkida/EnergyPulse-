"""Unified Phase 3 orchestration pipeline, chart generation, and French report."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import time
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.data_ingestion.utils import get_logger, save_json
from src.spark_processing.ingestion import check_available_disk_space
from src.spark_processing.spark_session import stop_spark_session

from .advanced_energy import run_advanced_energy_analytics
from .anomaly_detection import run_anomaly_detection
from .config import Phase3Config, get_phase3_config
from .forecasting import run_consumption_forecasting
from .graph_analytics import build_and_analyze_meter_graph, create_graphframes_spark_session
from .streaming_sim import run_streaming_simulation

logger = get_logger("energypulse.phase3.pipeline")


def generate_phase3_figures(cfg: Phase3Config) -> list[str]:
    """Generate publication-quality Matplotlib figures from Phase 3 outputs."""
    cfg.figures_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams["axes.grid"] = True
    plt.rcParams["grid.alpha"] = 0.3
    generated: list[str] = []

    # 1. Seasonal & Hourly Profile (Std vs ToU)
    hourly_csv = cfg.reports_dir / "hourly_seasonal_profiles.csv"
    if hourly_csv.exists():
        hdf = pd.read_csv(hourly_csv)
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), sharey=True)
        season_colors = {
            "Winter": "#2a4c69",
            "Spring": "#2e8b57",
            "Summer": "#e67e22",
            "Autumn": "#8e44ad",
        }
        for ax, t_type in zip(axes, ["Std", "ToU"]):
            sub = hdf[(hdf["tariff_type"] == t_type) & (hdf["day_type"] == "Weekday")]
            for season, grp in sub.groupby("season"):
                g = grp.sort_values("hour_of_day")
                ax.plot(
                    g["hour_of_day"],
                    g["mean_kwh"],
                    marker="o",
                    markersize=3.5,
                    linewidth=2,
                    label=season,
                    color=season_colors.get(season, "#555555"),
                )
            ax.set_title(f"Profil horaire saisonnier — Compteurs {t_type} (Semaine)")
            ax.set_xlabel("Heure de la journée")
            ax.set_xticks(range(0, 24, 2))
            ax.legend(title="Saison")
        axes[0].set_ylabel("Consommation moyenne (kWh / 30 min)")
        fig.tight_layout()
        p1 = cfg.figures_dir / "phase3_seasonal_hourly_profiles.png"
        fig.savefig(p1, dpi=150)
        plt.close(fig)
        generated.append(str(p1))

    # 2. Forecast Actual vs Predicted (Test period)
    pred_csv = cfg.reports_dir / "forecast_test_predictions.csv"
    if pred_csv.exists():
        pdf = pd.read_csv(pred_csv)
        pdf["measure_hour"] = pd.to_datetime(pdf["measure_hour"])
        sub = pdf[pdf["tariff_type"] == "Std"].sort_values("measure_hour").head(24 * 14)
        fig, ax = plt.subplots(figsize=(11.5, 4.3))
        ax.plot(sub["measure_hour"], sub["mean_kwh"], label="Réel (Std)", color="#2a4c69", linewidth=1.8)
        ax.plot(
            sub["measure_hour"],
            sub["predicted_mean_kwh"],
            label="Prédit (Spark MLlib)",
            color="#e74c3c",
            linestyle="--",
            linewidth=1.8,
        )
        ax.set_title("Prévision horaire Spark MLlib vs Valeurs Réelles (14 jours de test — Std)")
        ax.set_xlabel("Date / Heure (UTC)")
        ax.set_ylabel("Moyenne (kWh / 30 min)")
        ax.legend()
        fig.autofmt_xdate()
        fig.tight_layout()
        p2 = cfg.figures_dir / "phase3_forecast_actual_vs_pred.png"
        fig.savefig(p2, dpi=150)
        plt.close(fig)
        generated.append(str(p2))

    # 3. MLlib KMeans Clusters & Anomaly Outliers
    outliers_csv = cfg.reports_dir / "mllib_profile_outliers_top20.csv"
    anomaly_json = cfg.reports_dir / "anomaly_detection_summary.json"
    if outliers_csv.exists() and anomaly_json.exists():
        import json  # noqa: PLC0415

        anom_data = json.loads(anomaly_json.read_text(encoding="utf-8"))
        c_df = pd.DataFrame(anom_data["mllib_kmeans_clustering"]["cluster_summary"])
        fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
        axes[0].bar(
            c_df["cluster_id"].astype(str),
            c_df["meter_count"],
            color="#2a4c69",
        )
        axes[0].set_title("Répartition des compteurs par cluster MLlib KMeans")
        axes[0].set_xlabel("Cluster ID")
        axes[0].set_ylabel("Nombre de compteurs")

        axes[1].bar(
            c_df["cluster_id"].astype(str),
            c_df["avg_mean_kwh"],
            color="#2e8b57",
        )
        axes[1].set_title("Consommation moyenne par cluster (kWh / 30 min)")
        axes[1].set_xlabel("Cluster ID")
        axes[1].set_ylabel("Moyenne (kWh)")
        fig.tight_layout()
        p3 = cfg.figures_dir / "phase3_mllib_clusters.png"
        fig.savefig(p3, dpi=150)
        plt.close(fig)
        generated.append(str(p3))

    # 4. Streaming Windowed Replay Chart
    stream_csv = cfg.reports_dir / "streaming_windowed_results.csv"
    if stream_csv.exists():
        sdf = pd.read_csv(stream_csv)
        sdf["window_start"] = pd.to_datetime(sdf["window_start"])
        fig, ax = plt.subplots(figsize=(10.5, 4.2))
        for t_type, grp in sdf.groupby("tariff_type"):
            g = grp.sort_values("window_start")
            ax.plot(
                g["window_start"].dt.strftime("%H:%M"),
                g["total_kwh"],
                marker="o",
                linewidth=2,
                label=t_type,
            )
        ax.set_title("Simulation Spark Structured Streaming — Consommation horaire par fenêtre")
        ax.set_xlabel("Fenêtre horaire (UTC)")
        ax.set_ylabel("Total fenêtre (kWh)")
        ax.tick_params(axis="x", rotation=45)
        ax.legend(title="Type tarif")
        fig.tight_layout()
        p4 = cfg.figures_dir / "phase3_streaming_windows.png"
        fig.savefig(p4, dpi=150)
        plt.close(fig)
        generated.append(str(p4))

    return generated


def _write_phase3_markdown_report(manifest: dict[str, Any], output_path: Path) -> None:
    """Write a comprehensive French Phase 3 technical summary report."""
    adv = manifest.get("advanced_energy", {})
    anom = manifest.get("anomaly_detection", {})
    fc = manifest.get("forecasting", {})
    gf = manifest.get("graph_analytics", {})
    st = manifest.get("streaming_simulation", {})
    timings = manifest.get("timings_seconds", {})

    mp = adv.get("meter_profiles_summary", {})
    stat_anom = anom.get("statistical_point_anomalies", {})
    kmeans_anom = anom.get("mllib_kmeans_clustering", {})

    lines = [
        "# Rapport Technique Phase 3 — Analyses Avancées, MLlib, GraphFrames & Streaming",
        "",
        f"**Généré le (UTC) :** `{manifest['generated_at_utc']}`",
        "",
        "## 1. Analyses énergétiques avancées (`advanced_energy.py`)",
        "",
        f"- **Compteurs profilés :** {mp.get('meter_count', 0):,}".replace(",", " "),
        f"- **Quartiles de consommation moyenne :** Q25={mp.get('mean_kwh_quartiles', {}).get('q25')}, "
        f"Médiane={mp.get('mean_kwh_quartiles', {}).get('q50')}, Q75={mp.get('mean_kwh_quartiles', {}).get('q75')} kWh",
        f"- **Note sur `Acorn` :** {adv.get('tariff_elasticity_2013', {}).get('acorn_note', '')}",
        "",
        "## 2. Détection d'anomalies (`anomaly_detection.py`)",
        "",
        f"- **Méthode statistique (Z-score >= {stat_anom.get('zscore_threshold')}, kWh >= {stat_anom.get('min_kwh_filter')}) :** "
        f"{stat_anom.get('total_flagged_events', 0):,} événements atypiques sur {stat_anom.get('affected_meters_count', 0):,} compteurs "
        f"(Z-score max = {stat_anom.get('max_z_score')})".replace(",", " "),
        f"- **Clustering Spark MLlib (`KMeans` k={kmeans_anom.get('k')}) :** "
        f"score Silhouette = **{kmeans_anom.get('silhouette_score')}**, "
        f"{kmeans_anom.get('profile_outlier_count', 0)} profils atypiques (> P95 distance centroïde).",
        "",
        "## 3. Prévision de consommation (`forecasting.py` — Spark MLlib)",
        "",
        f"- **Séparation chronologique stricte :** Entraînement `< {fc.get('split_date_utc')}` ({fc.get('train_rows', 0):,} lignes horaires) | "
        f"Test `>= {fc.get('split_date_utc')}` ({fc.get('test_rows', 0):,} lignes horaires)".replace(",", " "),
        f"- **Meilleur modèle retenu :** `{fc.get('best_model')}`",
        "",
        "| Modèle Spark MLlib | RMSE (kWh) | MAE (kWh) | R² |",
        "|---|---|---|---|",
    ]
    for m in fc.get("models_compared", []):
        lines.append(f"| `{m['model_name']}` | {m['rmse_kwh']} | {m['mae_kwh']} | {m['r2_score']} |")

    lines.extend([
        "",
        "## 4. Analyse de graphe (`graph_analytics.py` — GraphFrames)",
        "",
        f"- **Moteur :** {gf.get('engine')}",
        f"- **Graphe de similarité comportementale :** {gf.get('vertex_count', 0)} nœuds (compteurs), "
        f"{gf.get('directed_edge_count', 0)} arêtes orientées ({gf.get('undirected_pair_count', 0)} paires, seuil cosinus >= {gf.get('similarity_threshold')})",
        f"- **Composantes connexes :** {gf.get('connected_components_count', 0)} | **Communautés LPA :** {gf.get('lpa_communities_count', 0)}",
        f"- **Paires inter-tarifs (`Std` ↔ `ToU`) détectées par motif :** {gf.get('cross_tariff_std_tou_pairs', 0)}",
        "",
        "## 5. Simulation temps réel (`streaming_sim.py` — Spark Structured Streaming)",
        "",
        f"- **Date historique rejouée :** `{st.get('replay_setup', {}).get('replay_date')}` ({st.get('batches_executed', 0)} micro-lots CSV)",
        f"- **Événements traités :** {st.get('total_events_processed', 0):,} | **Fenêtres 1h :** {st.get('window_count', 0)} | "
        f"**Alertes seuil >= {st.get('high_usage_alert_threshold_kwh')} kWh :** {st.get('total_high_usage_alerts', 0)}".replace(",", " "),
        "",
        "## 6. Temps d'exécution",
        "",
        f"- **Analyses énergétiques avancées :** {timings.get('advanced_energy_seconds', 0)} s",
        f"- **Détection d'anomalies (Z-score + KMeans) :** {timings.get('anomaly_detection_seconds', 0)} s",
        f"- **Prévision Spark MLlib (RF vs GBT) :** {timings.get('forecasting_seconds', 0)} s",
        f"- **GraphFrames (PageRank, CC, LPA, Motifs) :** {timings.get('graph_analytics_seconds', 0)} s",
        f"- **Spark Structured Streaming :** {timings.get('streaming_seconds', 0)} s",
        f"- **Durée totale Phase 3 :** {timings.get('total_seconds', 0)} s",
    ])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_phase3_pipeline(
    config: Phase3Config | None = None,
    skip_graph: bool = False,
) -> dict[str, Any]:
    """Execute the complete Phase 3 pipeline (Analytics, MLlib, GraphFrames, Streaming)."""
    cfg = config or get_phase3_config()
    cfg.ensure_directories()

    disk_before = check_available_disk_space(cfg.processed_dir, 2.0)
    logger.info("Starting Phase 3 pipeline (disk free: %.2f GiB)", disk_before["free_gb"])

    t_total = time.perf_counter()
    timings: dict[str, float] = {}
    manifest: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "disk_before": disk_before,
    }

    spark = create_graphframes_spark_session(cfg)
    try:
        t0 = time.perf_counter()
        manifest["advanced_energy"] = run_advanced_energy_analytics(spark, config=cfg)
        timings["advanced_energy_seconds"] = round(time.perf_counter() - t0, 2)

        t1 = time.perf_counter()
        manifest["anomaly_detection"] = run_anomaly_detection(spark, config=cfg)
        timings["anomaly_detection_seconds"] = round(time.perf_counter() - t1, 2)

        t2 = time.perf_counter()
        manifest["forecasting"] = run_consumption_forecasting(spark, config=cfg)
        timings["forecasting_seconds"] = round(time.perf_counter() - t2, 2)

        if not skip_graph:
            t3 = time.perf_counter()
            manifest["graph_analytics"] = build_and_analyze_meter_graph(spark, config=cfg)
            timings["graph_analytics_seconds"] = round(time.perf_counter() - t3, 2)

        t4 = time.perf_counter()
        manifest["streaming_simulation"] = run_streaming_simulation(spark, config=cfg)
        timings["streaming_seconds"] = round(time.perf_counter() - t4, 2)
    finally:
        stop_spark_session(spark, cleanup_local_dir=True)

    manifest["generated_figures"] = generate_phase3_figures(cfg)
    timings["total_seconds"] = round(time.perf_counter() - t_total, 2)
    manifest["timings_seconds"] = timings
    manifest["disk_after"] = check_available_disk_space(cfg.processed_dir, 0.5)

    manifest_path = save_json(manifest, cfg.metadata_dir / "phase3_manifest.json")
    _write_phase3_markdown_report(manifest, cfg.reports_dir / "phase3_report.md")
    logger.info("Phase 3 pipeline complete in %.2fs. Manifest: %s", timings["total_seconds"], manifest_path)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Run EnergyPulse Phase 3 complete analytics pipeline.")
    parser.add_argument("--skip-graph", action="store_true", help="Skip GraphFrames execution.")
    args = parser.parse_args()
    run_phase3_pipeline(skip_graph=args.skip_graph)


if __name__ == "__main__":
    main()
