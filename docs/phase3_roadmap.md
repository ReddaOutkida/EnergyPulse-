# EnergyPulse — Feuille de route Phase 3 (Intelligence et Aide à la Décision)

> **Statut :** Planifiée uniquement *(non implémentée dans la Phase 2)*.  
> Ce document présente l'architecture cible et les chantiers de la **Phase 3**, qui s'appuieront directement sur les jeux de données Parquet partitionnés et nettoyés produits en Phase 2 (`data/processed/consumption_parquet/` et `data/processed/consumption_2013_tou_enriched_parquet/`).

---

## 1. Analyses énergétiques avancées (F03, F04, F05, F07)

- **Indicateurs détaillés par compteur :** calcul des profils individuels (charge de base, pics, variabilité inter-journalière, régularité) sur les 5 566 compteurs.
- **Analyses temporelles fines :** décomposition horaire, journalière, hebdomadaire et saisonnière (hiver vs été, jours ouvrables vs week-ends).
- **Étude d'impact tarifaire 2013 (`ToU` vs `Std`) :** quantification de l'élasticité des foyers `ToU` durant les créneaux `High`, `Normal` et `Low` par rapport au groupe témoin `Std`.
- **Gestion des profils `Acorn` (F06) :** intégration conditionnelle si un fichier complémentaire de métadonnées foyers est ajouté ultérieurement (absent des 168 CSV initiaux).

---

## 2. Détection de consommations atypiques (F09 — Spark MLlib)

- **Approche statistique distribuée :** calcul de z-scores et d'intervalles interquartiles (IQR) par compteur et par tranche horaire sur `consumption_parquet`.
- **Modèles Spark MLlib :** exploration de clustering (`KMeans` / `BisectingKMeans` sur vecteurs de profil journalier 48 pas) et détection d'écarts par rapport aux centroïdes de profils.
- **Sortie métier :** génération d'une table d'alertes explicables (signal à examiner, sans assimilation automatique à une fraude ou panne).

---

## 3. Prédiction de la consommation électrique (F10 — Spark MLlib)

- **Ingénierie de variables temporelles :** extraction d'attributs calendaires (heure, jour de semaine, mois, saison, jours fériés UK), moyennes glissantes et valeurs décalées (*lags*).
- **Modélisation distribuée :** entraînement et validation temporelle (*train/test split* chronologique) avec `GBTRegressor` et `RandomForestRegressor` de Spark MLlib.
- **Évaluation :** suivi des métriques `RMSE`, `MAE` et `R²`.

---

## 4. Simulation temps réel (F11 — Spark Structured Streaming)

- **Rejeu contrôlé de l'historique :** lecture en flux de micro-lots CSV/Parquet simulant l'arrivée continue de mesures par tranches de 30 minutes.
- **Agrégations par fenêtres temporelles :** calcul incrémental des indicateurs sur fenêtres glissantes (*windowing* + *watermark*) et détection d'anomalies en flux.

---

## 5. Tableau de bord décisionnel (F08 — Streamlit)

- **Interface interactive :** application Streamlit consommant les agrégats Parquet / Spark SQL pré-calculés :
  - KPI globaux et courbes d'évolution temporelle ;
  - comparateur multi-compteurs et filtres par date/tarif ;
  - visualisation des périodes tarifaires `ToU` 2013 ;
  - consultation des anomalies détectées et des prévisions.
