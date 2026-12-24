"""EnergyPulse — Interactive Decision-Support Dashboard (Streamlit + Plotly)."""

from __future__ import annotations

import json
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.phase3_analytics.config import get_phase3_config  # noqa: E402

st.set_page_config(
    page_title="EnergyPulse — Tableau de Bord Décisionnel Big Data",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

CFG = get_phase3_config()


@st.cache_data(ttl=300)
def load_json_file(path_str: str) -> dict:
    p = Path(path_str)
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


@st.cache_data(ttl=300)
def load_parquet_df(path_str: str) -> pd.DataFrame:
    p = Path(path_str)
    if not p.exists():
        return pd.DataFrame()
    return pd.read_parquet(p)


@st.cache_data(ttl=300)
def load_csv_df(path_str: str) -> pd.DataFrame:
    p = Path(path_str)
    if not p.exists():
        return pd.DataFrame()
    return pd.read_csv(p)


def _build_network_plotly(nodes_df: pd.DataFrame, edges_df: pd.DataFrame) -> go.Figure:
    """Render an interactive Plotly network graph grouped by LPA community."""
    if nodes_df.empty:
        return go.Figure()

    nodes = nodes_df.sort_values(["lpa_community", "pagerank"], ascending=[True, False]).reset_index(drop=True)
    n_nodes = len(nodes)
    comm_ids = sorted(nodes["lpa_community"].unique().tolist())
    comm_centers = {
        cid: (
            3.2 * math.cos(2 * math.pi * idx / max(1, len(comm_ids))),
            3.2 * math.sin(2 * math.pi * idx / max(1, len(comm_ids))),
        )
        for idx, cid in enumerate(comm_ids)
    }

    pos: dict[str, tuple[float, float]] = {}
    for cid, grp in nodes.groupby("lpa_community"):
        cx, cy = comm_centers[cid]
        m = len(grp)
        radius = min(1.8, 0.35 + 0.08 * math.sqrt(m))
        for j, (_, row) in enumerate(grp.iterrows()):
            angle = 2 * math.pi * j / max(1, m)
            pos[row["id"]] = (cx + radius * math.cos(angle), cy + radius * math.sin(angle))

    # Draw undirected edges (src < dst)
    edge_x: list[float | None] = []
    edge_y: list[float | None] = []
    for _, erow in edges_df.iterrows():
        s, d = str(erow["src"]), str(erow["dst"])
        if s < d and s in pos and d in pos:
            x0, y0 = pos[s]
            x1, y1 = pos[d]
            edge_x.extend([x0, x1, None])
            edge_y.extend([y0, y1, None])

    edge_trace = go.Scatter(
        x=edge_x,
        y=edge_y,
        line=dict(width=0.7, color="rgba(130, 145, 165, 0.35)"),
        hoverinfo="none",
        mode="lines",
        name="Similarité profil >= 0.975",
    )

    fig = go.Figure(data=[edge_trace])
    palette = px.colors.qualitative.Set2
    for t_idx, t_type in enumerate(["Std", "ToU"]):
        sub = nodes[nodes["tariff_type"] == t_type]
        if sub.empty:
            continue
        xs = [pos[mid][0] for mid in sub["id"]]
        ys = [pos[mid][1] for mid in sub["id"]]
        sizes = [max(8, min(26, float(pr) * 8.0)) for pr in sub["pagerank"]]
        hovers = [
            f"<b>{r['id']}</b> ({r['tariff_type']})<br>"
            f"PageRank: {r['pagerank']:.4f} | Degré: {int(r['degree'])}<br>"
            f"Cluster KMeans: {int(r['cluster_id'])} | Communauté LPA: {int(r['lpa_community'])}<br>"
            f"Moyenne: {r['mean_kwh']:.4f} kWh | Pic: {int(r['peak_hour'])}h"
            for _, r in sub.iterrows()
        ]
        fig.add_trace(
            go.Scatter(
                x=xs,
                y=ys,
                mode="markers",
                name=f"Compteurs {t_type} ({len(sub)})",
                text=hovers,
                hoverinfo="text",
                marker=dict(
                    size=sizes,
                    color="#2a4c69" if t_type == "Std" else "#e67e22",
                    line=dict(width=1, color="white"),
                ),
            )
        )

    fig.update_layout(
        title=f"Graphe de similarité comportementale GraphFrames ({n_nodes} compteurs, taille = PageRank)",
        showlegend=True,
        hovermode="closest",
        margin=dict(b=15, l=15, r=15, t=45),
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        height=540,
    )
    return fig


def main() -> None:
    st.title("⚡ EnergyPulse — Plateforme Décisionnelle Big Data")
    st.caption(
        "EMSI Marrakech (2026–2027) | Low Carbon London (167,82 M mesures dédupliquées) | "
        "Apache Spark · MLlib · GraphFrames · Structured Streaming"
    )

    phase2_sql = load_json_file(str(PROJECT_ROOT / "reports" / "spark_processing" / "spark_sql_results.json"))
    phase3_manifest = load_json_file(str(CFG.metadata_dir / "phase3_manifest.json"))

    daily_df = load_parquet_df(str(CFG.phase3_data_dir / "daily_consumption_summary.parquet"))
    meter_profiles_df = load_parquet_df(str(CFG.phase3_data_dir / "meter_profiles.parquet"))
    clusters_df = load_parquet_df(str(CFG.phase3_data_dir / "meter_clusters_mllib.parquet"))
    graph_nodes_df = load_parquet_df(str(CFG.phase3_data_dir / "graph_nodes.parquet"))
    graph_edges_df = load_parquet_df(str(CFG.phase3_data_dir / "graph_edges.parquet"))
    stream_windows_df = load_parquet_df(str(CFG.streaming_output_dir / "windowed_aggregates.parquet"))

    seasonal_hourly_df = load_csv_df(str(CFG.reports_dir / "hourly_seasonal_profiles.csv"))
    elasticity_df = load_csv_df(str(CFG.reports_dir / "tou_vs_std_2013_elasticity.csv"))
    alerts_df = load_csv_df(str(CFG.reports_dir / "anomaly_alerts_top500.csv"))
    forecast_df = load_csv_df(str(CFG.reports_dir / "forecast_test_predictions.csv"))
    monthly_p2_df = load_csv_df(str(PROJECT_ROOT / "reports" / "spark_processing" / "monthly_consumption_summary.csv"))

    # Sidebar global filters
    st.sidebar.header("Filtres globaux")
    tariff_filter = st.sidebar.multiselect(
        "Type de tarif",
        options=["Std", "ToU"],
        default=["Std", "ToU"],
    )
    if not tariff_filter:
        tariff_filter = ["Std", "ToU"]

    if not daily_df.empty:
        daily_df["measure_date"] = pd.to_datetime(daily_df["measure_date"])
        min_d = daily_df["measure_date"].min().date()
        max_d = daily_df["measure_date"].max().date()
        date_range = st.sidebar.date_input(
            "Période d'analyse",
            value=(min_d, max_d),
            min_value=min_d,
            max_value=max_d,
        )
        if isinstance(date_range, (tuple, list)) and len(date_range) == 2:
            d_start, d_end = pd.Timestamp(date_range[0]), pd.Timestamp(date_range[1])
        else:
            d_start, d_end = pd.Timestamp(min_d), pd.Timestamp(max_d)
    else:
        d_start, d_end = None, None

    st.sidebar.markdown("---")
    st.sidebar.info(
        "**Architecture :**\n"
        "- Base Spark SQL : `energypulse`\n"
        "- Parquet nettoyé : `566,17 Mo`\n"
        "- MLlib : `KMeans`, `RF`, `GBT`\n"
        "- Graphe : `GraphFrames 0.8.3`\n"
        "- Flux : `Structured Streaming`"
    )

    tabs = st.tabs([
        "1. Vue Globale (F03)",
        "2. Compteurs & Temporel (F04–F05)",
        "3. Tarifs 2013 ToU (F07)",
        "4. Anomalies MLlib (F09)",
        "5. Prévision MLlib (F10)",
        "6. Graphe GraphFrames",
        "7. Streaming Temps Réel (F11)",
    ])

    # ------------------------------------------------------------------
    # TAB 1: Global Overview
    # ------------------------------------------------------------------
    with tabs[0]:
        kpis = phase2_sql.get("global_kpis", {})
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Mesures dédupliquées", f"{kpis.get('total_records', 0):,}".replace(",", " "))
        c2.metric("Compteurs distincts", f"{kpis.get('distinct_meters', 0):,}".replace(",", " "))
        c3.metric("Consommation cumulée", f"{kpis.get('total_kwh', 0) / 1e6:.2f} GWh")
        c4.metric("Moyenne / 30 min", f"{kpis.get('mean_kwh', 0):.4f} kWh")

        if not daily_df.empty and d_start is not None:
            filtered_daily = daily_df[
                (daily_df["tariff_type"].isin(tariff_filter))
                & (daily_df["measure_date"] >= d_start)
                & (daily_df["measure_date"] <= d_end)
            ]
            col_left, col_right = st.columns([2, 1])
            with col_left:
                fig_daily = px.line(
                    filtered_daily,
                    x="measure_date",
                    y="mean_kwh",
                    color="tariff_type",
                    title="Évolution journalière de la consommation moyenne (Std vs ToU)",
                    labels={"measure_date": "Date", "mean_kwh": "Moyenne (kWh / 30 min)", "tariff_type": "Tarif"},
                    color_discrete_map={"Std": "#2a4c69", "ToU": "#e67e22"},
                )
                st.plotly_chart(fig_daily, use_container_width=True)

            with col_right:
                season_csv = load_csv_df(str(CFG.reports_dir / "seasonal_summary.csv"))
                if not season_csv.empty:
                    sub_s = season_csv[season_csv["tariff_type"].isin(tariff_filter)]
                    fig_s = px.bar(
                        sub_s,
                        x="season",
                        y="mean_kwh",
                        color="tariff_type",
                        barmode="group",
                        title="Consommation moyenne par saison",
                        labels={"season": "Saison", "mean_kwh": "Moyenne (kWh)", "tariff_type": "Tarif"},
                        color_discrete_map={"Std": "#2a4c69", "ToU": "#e67e22"},
                    )
                    st.plotly_chart(fig_s, use_container_width=True)

        if not monthly_p2_df.empty:
            monthly_p2_df["ym"] = (
                monthly_p2_df["year"].astype(str)
                + "-"
                + monthly_p2_df["month"].astype(str).str.zfill(2)
            )
            fig_m = px.bar(
                monthly_p2_df,
                x="ym",
                y="total_kwh",
                title="Volume mensuel total (kWh) — Parc complet",
                labels={"ym": "Mois", "total_kwh": "Total (kWh)"},
                color_discrete_sequence=["#2a4c69"],
            )
            st.plotly_chart(fig_m, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 2: Per-meter & Temporal Analysis
    # ------------------------------------------------------------------
    with tabs[1]:
        st.subheader("Profils individuels et comparateur multi-compteurs")
        if not meter_profiles_df.empty:
            mp_filt = meter_profiles_df[meter_profiles_df["tariff_type"].isin(tariff_filter)]
            tier_options = sorted(mp_filt["consumption_tier"].dropna().unique().tolist())
            selected_tiers = st.multiselect("Segment de consommation", tier_options, default=tier_options)
            mp_view = mp_filt[mp_filt["consumption_tier"].isin(selected_tiers)]

            col_a, col_b = st.columns(2)
            with col_a:
                meter_ids = sorted(mp_view["lcl_id"].tolist())
                chosen_meters = st.multiselect(
                    "Sélectionner jusqu'à 10 compteurs à comparer",
                    options=meter_ids,
                    default=meter_ids[:5],
                    max_selections=10,
                )
                if chosen_meters:
                    comp_df = mp_view[mp_view["lcl_id"].isin(chosen_meters)].sort_values("total_kwh", ascending=False)
                    fig_comp = px.bar(
                        comp_df,
                        x="lcl_id",
                        y="mean_kwh",
                        color="tariff_type",
                        error_y="stddev_kwh",
                        title="Comparaison moyenne ± écart-type par compteur",
                        labels={"lcl_id": "Compteur", "mean_kwh": "Moyenne (kWh / 30 min)"},
                        color_discrete_map={"Std": "#2a4c69", "ToU": "#e67e22"},
                    )
                    st.plotly_chart(fig_comp, use_container_width=True)
                    st.dataframe(
                        comp_df[["lcl_id", "tariff_type", "consumption_tier", "measurement_count", "total_kwh", "mean_kwh", "cv_variability", "zero_pct"]],
                        use_container_width=True,
                    )

            with col_b:
                sample_scatter = mp_view.sample(min(1500, len(mp_view)), random_state=42)
                fig_sc = px.scatter(
                    sample_scatter,
                    x="mean_kwh",
                    y="cv_variability",
                    color="consumption_tier",
                    hover_data=["lcl_id", "tariff_type", "total_kwh"],
                    title="Dispersion : Consommation moyenne vs Régularité (CV)",
                    labels={"mean_kwh": "Moyenne (kWh / 30 min)", "cv_variability": "Coefficient de variation (σ/μ)"},
                )
                st.plotly_chart(fig_sc, use_container_width=True)

        if not seasonal_hourly_df.empty:
            st.subheader("Profil horaire saisonnier (Semaine vs Week-end)")
            sel_season = st.selectbox("Saison", ["Winter", "Spring", "Summer", "Autumn"])
            sh_sub = seasonal_hourly_df[
                (seasonal_hourly_df["season"] == sel_season)
                & (seasonal_hourly_df["tariff_type"].isin(tariff_filter))
            ]
            fig_sh = px.line(
                sh_sub,
                x="hour_of_day",
                y="mean_kwh",
                color="day_type",
                line_dash="tariff_type",
                markers=True,
                title=f"Courbe horaire moyenne ({sel_season}) — Semaine vs Week-end",
                labels={"hour_of_day": "Heure", "mean_kwh": "Moyenne (kWh / 30 min)", "day_type": "Jour"},
            )
            st.plotly_chart(fig_sh, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 3: 2013 Tariff Analysis
    # ------------------------------------------------------------------
    with tabs[2]:
        st.subheader("Impact des tarifs dynamiques 2013 (ToU vs Std)")
        st.info(
            "Conformément aux contraintes de `Tariffs.xlsx`, le rapprochement tarifaire porte exclusivement sur l'année **2013** "
            "(18 879 437 mesures `ToU` appariées à 99,999974 %, comparées au groupe témoin `Std`)."
        )
        if not elasticity_df.empty:
            col1, col2 = st.columns([1.3, 1])
            with col1:
                fig_el = px.bar(
                    elasticity_df,
                    x="tariff_period",
                    y="mean_kwh",
                    color="tariff_type",
                    barmode="group",
                    title="Consommation moyenne 2013 selon la période tarifaire (Std vs ToU)",
                    labels={"tariff_period": "Période tarifaire", "mean_kwh": "Moyenne (kWh / 30 min)"},
                    color_discrete_map={"Std": "#2a4c69", "ToU": "#e67e22"},
                )
                st.plotly_chart(fig_el, use_container_width=True)
            with col2:
                deltas = phase3_manifest.get("advanced_energy", {}).get("tariff_elasticity_2013", {}).get("tou_vs_std_pct_deltas", [])
                if deltas:
                    st.markdown("#### Écart relatif `ToU` vs témoin `Std` (2013)")
                    st.dataframe(pd.DataFrame(deltas), use_container_width=True)
                st.dataframe(elasticity_df, use_container_width=True)

        tou_hourly = load_csv_df(str(PROJECT_ROOT / "reports" / "spark_processing" / "tou_2013_hourly_profile.csv"))
        if not tou_hourly.empty:
            tou_hourly = tou_hourly.dropna(subset=["mean_kwh"])
            fig_th = px.line(
                tou_hourly,
                x="hour_of_day",
                y="mean_kwh",
                color="tariff_period",
                markers=True,
                title="Profil horaire moyen des compteurs ToU 2013 par tranche tarifaire",
                color_discrete_map={"High": "#c0392b", "Low": "#2e8b57", "Normal": "#2a4c69"},
            )
            st.plotly_chart(fig_th, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 4: Anomaly Detection (MLlib + Z-score)
    # ------------------------------------------------------------------
    with tabs[3]:
        st.subheader("Détection de consommations atypiques (Z-score & Spark MLlib KMeans)")
        anom_meta = phase3_manifest.get("anomaly_detection", {})
        stat_m = anom_meta.get("statistical_point_anomalies", {})
        km_m = anom_meta.get("mllib_kmeans_clustering", {})

        a1, a2, a3, a4 = st.columns(4)
        a1.metric("Événements Z-score >= 4", f"{stat_m.get('total_flagged_events', 0):,}".replace(",", " "))
        a2.metric("Compteurs concernés", f"{stat_m.get('affected_meters_count', 0):,}".replace(",", " "))
        a3.metric("Silhouette KMeans (k=4)", f"{km_m.get('silhouette_score', 0)}")
        a4.metric("Profils atypiques (> P95)", f"{km_m.get('profile_outlier_count', 0)}")

        st.warning(
            "Note méthodologique : une anomalie détectée constitue un **signal statistique à examiner** "
            "et ne représente pas automatiquement une panne ou une fraude."
        )

        if not clusters_df.empty:
            cl_view = clusters_df[clusters_df["tariff_type"].isin(tariff_filter)]
            c_left, c_right = st.columns(2)
            with c_left:
                fig_cl = px.scatter(
                    cl_view.sample(min(1800, len(cl_view)), random_state=42),
                    x="mean_kwh",
                    y="centroid_distance",
                    color=cl_view.sample(min(1800, len(cl_view)), random_state=42)["cluster_id"].astype(str),
                    symbol="is_profile_outlier",
                    hover_data=["lcl_id", "tariff_type", "cv_variability"],
                    title="Distance au centroïde MLlib KMeans (détection de profils atypiques)",
                    labels={"mean_kwh": "Moyenne (kWh)", "centroid_distance": "Distance au centroïde", "color": "Cluster"},
                )
                st.plotly_chart(fig_sc if False else fig_cl, use_container_width=True)
            with c_right:
                c_sum = pd.DataFrame(km_m.get("cluster_summary", []))
                if not c_sum.empty:
                    st.markdown("#### Synthèse des clusters comportementaux (Spark MLlib)")
                    st.dataframe(c_sum, use_container_width=True)

        if not alerts_df.empty:
            st.markdown("#### Top alertes statistiques ponctuelles (échantillon à examiner)")
            min_z = st.slider("Seuil minimal de Z-score affiché", 4.0, float(alerts_df["z_score"].max()), 6.0, 0.5)
            filt_alerts = alerts_df[
                (alerts_df["z_score"] >= min_z) & (alerts_df["tariff_type"].isin(tariff_filter))
            ]
            st.dataframe(filt_alerts.head(100), use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 5: Forecasting (Spark MLlib)
    # ------------------------------------------------------------------
    with tabs[4]:
        st.subheader("Prévision horaire de la consommation (Spark MLlib)")
        fc_meta = phase3_manifest.get("forecasting", {})
        models_df = pd.DataFrame(fc_meta.get("models_compared", []))
        if not models_df.empty:
            c1, c2 = st.columns([1, 1.3])
            with c1:
                st.markdown(f"**Meilleur modèle retenu :** `{fc_meta.get('best_model')}`")
                st.caption(
                    f"Split chronologique strict : entraînement < `{fc_meta.get('split_date_utc')}` "
                    f"({fc_meta.get('train_rows', 0):,} h) | test ({fc_meta.get('test_rows', 0):,} h)".replace(",", " ")
                )
                st.dataframe(models_df, use_container_width=True)
            with c2:
                imp_df = pd.DataFrame(fc_meta.get("feature_importances", [])).head(10)
                if not imp_df.empty:
                    fig_imp = px.bar(
                        imp_df.sort_values("importance", ascending=True),
                        x="importance",
                        y="feature",
                        orientation="h",
                        title="Importance des variables explicatives (Spark MLlib)",
                        color_discrete_sequence=["#2a4c69"],
                    )
                    st.plotly_chart(fig_imp, use_container_width=True)

        if not forecast_df.empty:
            forecast_df["measure_hour"] = pd.to_datetime(forecast_df["measure_hour"])
            sel_fc_tariff = st.radio("Série tarifaire de test", ["Std", "ToU"], horizontal=True)
            max_days = st.slider("Nombre de jours de test affichés", 3, 60, 14)
            sub_fc = (
                forecast_df[forecast_df["tariff_type"] == sel_fc_tariff]
                .sort_values("measure_hour")
                .head(max_days * 24)
            )
            fig_fc = go.Figure()
            fig_fc.add_trace(
                go.Scatter(x=sub_fc["measure_hour"], y=sub_fc["mean_kwh"], name="Observé", line=dict(color="#2a4c69", width=2))
            )
            fig_fc.add_trace(
                go.Scatter(
                    x=sub_fc["measure_hour"],
                    y=sub_fc["predicted_mean_kwh"],
                    name="Prédit (MLlib)",
                    line=dict(color="#e74c3c", dash="dash", width=2),
                )
            )
            fig_fc.update_layout(
                title=f"Prévision vs Réalité sur la période de test ({sel_fc_tariff})",
                xaxis_title="Date / Heure (UTC)",
                yaxis_title="Moyenne (kWh / 30 min)",
            )
            st.plotly_chart(fig_fc, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 6: GraphFrames Meter Network
    # ------------------------------------------------------------------
    with tabs[5]:
        st.subheader("Analyse de graphe des compteurs (GraphFrames / GraphX)")
        gf_meta = phase3_manifest.get("graph_analytics", {})
        g1, g2, g3, g4 = st.columns(4)
        g1.metric("Nœuds (compteurs)", gf_meta.get("vertex_count", 0))
        g2.metric("Paires similaires", gf_meta.get("undirected_pair_count", 0))
        g3.metric("Communautés LPA", gf_meta.get("lpa_communities_count", 0))
        g4.metric("Paires inter-tarifs Std↔ToU", gf_meta.get("cross_tariff_std_tou_pairs", 0))

        if not graph_nodes_df.empty and not graph_edges_df.empty:
            fig_net = _build_network_plotly(graph_nodes_df, graph_edges_df)
            st.plotly_chart(fig_net, use_container_width=True)
            st.markdown("#### Compteurs les plus centraux (PageRank GraphFrames)")
            st.dataframe(
                graph_nodes_df.sort_values("pagerank", ascending=False).head(15),
                use_container_width=True,
            )

    # ------------------------------------------------------------------
    # TAB 7: Real-Time Streaming Simulator
    # ------------------------------------------------------------------
    with tabs[6]:
        st.subheader("Simulation de flux temps réel (Spark Structured Streaming)")
        st_meta = phase3_manifest.get("streaming_simulation", {})
        s1, s2, s3, s4 = st.columns(4)
        s1.metric("Micro-lots rejoués", st_meta.get("batches_executed", 0))
        s2.metric("Événements traités", f"{st_meta.get('total_events_processed', 0):,}".replace(",", " "))
        s3.metric("Fenêtres horaires (1h)", st_meta.get("window_count", 0))
        s4.metric("Alertes >= 2.0 kWh", st_meta.get("total_high_usage_alerts", 0))

        if not stream_windows_df.empty:
            stream_windows_df["window_start"] = pd.to_datetime(stream_windows_df["window_start"])
            sw_view = stream_windows_df[stream_windows_df["tariff_type"].isin(tariff_filter)].sort_values("window_start")
            fig_st = px.line(
                sw_view,
                x="window_start",
                y="total_kwh",
                color="tariff_type",
                markers=True,
                title="Consommation agrégée par fenêtre glissante (1h) — Rejeu Structured Streaming",
                labels={"window_start": "Début de fenêtre (UTC)", "total_kwh": "Total fenêtre (kWh)"},
                color_discrete_map={"Std": "#2a4c69", "ToU": "#e67e22"},
            )
            st.plotly_chart(fig_st, use_container_width=True)
            st.dataframe(sw_view, use_container_width=True)


if __name__ == "__main__":
    main()
