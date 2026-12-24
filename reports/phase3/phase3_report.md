# Rapport Technique Phase 3 — Analyses Avancées, MLlib, GraphFrames & Streaming

**Généré le (UTC) :** `2026-12-24T17:59:57.309432+00:00`

## 1. Analyses énergétiques avancées (`advanced_energy.py`)

- **Compteurs profilés :** 5 566
- **Quartiles de consommation moyenne :** Q25=0.112134, Médiane=0.17358, Q75=0.267137 kWh
- **Note sur `Acorn` :** Les attributs Acorn et Acorn_grouped sont absents des 168 CSV sources ; la segmentation repose sur les niveaux de consommation (quartiles) et le type tarifaire (Std/ToU).

## 2. Détection d'anomalies (`anomaly_detection.py`)

- **Méthode statistique (Z-score >= 4.0  kWh >= 1.5) :** 449 752 événements atypiques sur 4 250 compteurs (Z-score max = 72.282)
- **Clustering Spark MLlib (`KMeans` k=4) :** score Silhouette = **0.2547**, 279 profils atypiques (> P95 distance centroïde).

## 3. Prévision de consommation (`forecasting.py` — Spark MLlib)

- **Séparation chronologique stricte :** Entraînement `< 2013-11-01 00:00:00` (33 194 lignes horaires) | Test `>= 2013-11-01 00:00:00` (5 714 lignes horaires)
- **Meilleur modèle retenu :** `GBTRegressor`

| Modèle Spark MLlib | RMSE (kWh) | MAE (kWh) | R² |
|---|---|---|---|
| `RandomForestRegressor` | 0.010333 | 0.007607 | 0.98318 |
| `GBTRegressor` | 0.009707 | 0.007147 | 0.98515 |

## 4. Analyse de graphe (`graph_analytics.py` — GraphFrames)

- **Moteur :** GraphFrames 0.8.3 (Spark 3.5 / Scala 2.12, backed by GraphX)
- **Graphe de similarité comportementale :** 240 nœuds (compteurs), 1534 arêtes orientées (767 paires, seuil cosinus >= 0.975)
- **Composantes connexes :** 22 | **Communautés LPA :** 43
- **Paires inter-tarifs (`Std` ↔ `ToU`) détectées par motif :** 383

## 5. Simulation temps réel (`streaming_sim.py` — Spark Structured Streaming)

- **Date historique rejouée :** `2013-01-15` (12 micro-lots CSV)
- **Événements traités :** 5 759 | **Fenêtres 1h :** 48 | **Alertes seuil >= 2.0 kWh :** 65

## 6. Temps d'exécution

- **Analyses énergétiques avancées :** 263.23 s
- **Détection d'anomalies (Z-score + KMeans) :** 609.55 s
- **Prévision Spark MLlib (RF vs GBT) :** 1758.63 s
- **GraphFrames (PageRank, CC, LPA, Motifs) :** 316.24 s
- **Spark Structured Streaming :** 290.56 s
- **Durée totale Phase 3 :** 3250.71 s
