# EnergyPulse — Plateforme Décisionnelle Big Data (Phases 1, 2 & 3)

**Module académique :** Processus Décisionnel Big Data — EMSI Marrakech (2026–2027)  
**Encadrante :** Pr. BENHADDI Meriem  
**Réalisé par :** ETTAOUSSI Nouhaila & OUTKIDA Redda  
**Branche active :** `feature/phase-3-advanced-analytics` (basée sur `feature/rdd-spark-database` et `feature/phase-2-spark`)  

---

## 1. Présentation d'EnergyPulse

**EnergyPulse** est une plateforme d'analyse intelligente de la consommation électrique à grande échelle issue de compteurs intelligents (*smart meters*). L'architecture globale du projet prévoit à terme le traitement distribué sous Apache Spark (RDD, DataFrames, Spark SQL), l'analyse énergétique et tarifaire, la détection de consommations atypiques (Spark MLlib), la prédiction, la simulation de flux en temps réel (Spark Structured Streaming) et un tableau de bord décisionnel (Streamlit).

## 2. Objectif de la phase actuelle (Section 3.1.1)

Conformément au **Chapitre 3 — Section 3.1.1 (*Gestion et importation des données*)** du rapport académique, cette première phase implémente exclusivement l'ingestion, l'inspection, la validation et la préparation initiale des données sources :

1. Importer et extraire de manière fiable les 168 fichiers CSV de consommation électrique.
2. Charger et inspecter le fichier complémentaire des tarifs d'utilisation (`Tariffs.xlsx`).
3. Lire et vérifier la structure réelle des fichiers (colonnes, en-têtes, types).
4. Contrôler les types des colonnes et convertir de façon sûre les dates et valeurs numériques.
5. Identifier les valeurs manquantes, les valeurs invalides/suspectes et les zéros légitimes.
6. Contrôler les doublons et préparer les contrats de schéma pour les traitements distribués ultérieurs (sans introduire Apache Spark ni charger l'intégralité des 167,9 millions de lignes en un seul DataFrame Pandas).

## 3. Source des données

- **Jeu de données public :** *SmartMeter Energy Consumption Data in London Households* (*Low Carbon London*)  
- **Lien officiel :** https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d  
- **Fichiers sources fournis :**
  - `dataset/Partitioned LCL Data.zip` (758,86 Mo compressés, contenant 168 fichiers CSV).
  - `dataset/Tariffs.xlsx` (245 384 octets, tarifs dynamiques *Time of Use* pour l'année 2013).

## 4. Organisation du dépôt et des données

```text
EnergyPulse/
├── dataset/                        # Fichiers originaux intacts (ignorés par Git)
│   ├── Partitioned LCL Data.zip
│   └── Tariffs.xlsx
├── data/
│   ├── raw/
│   │   ├── consumption/            # 168 fichiers CSV extraits (7,96 Go, ignorés par Git)
│   │   └── tariffs/                # Copie vérifiée (SHA-256) de Tariffs.xlsx
│   ├── processed/                  # Échantillons, tarifs nettoyés et datasets Parquet (ignorés par Git)
│   └── metadata/                   # Inventaires, manifestes (Phases 1 & 2) et contrats de schéma JSON
├── docs/
│   └── phase3_roadmap.md           # Feuille de route planifiée pour la Phase 3
├── notebooks/
│   ├── 01_data_exploration.ipynb   # Phase 1 : exploration et validation par chunks
│   ├── 02_spark_processing.ipynb   # Phase 2 : ingestion Spark, Parquet et requêtes Spark SQL
│   └── 03_rdd_processing.ipynb     # Amélioration 1 : transformations/actions Spark RDD
├── src/
│   ├── data_ingestion/             # Phase 1 : ingestion, qualité et contrats de schéma
│   │   ├── __init__.py
│   │   ├── config.py               # Configuration centralisée des chemins et paramètres
│   │   ├── extract.py              # Extraction et vérification d'intégrité ZIP / XLSX
│   │   ├── inspect_consumption.py  # Inspection par chunks des 168 CSV
│   │   ├── inspect_tariffs.py      # Inspection OpenPyXL / Pandas de Tariffs.xlsx
│   │   ├── data_quality.py         # Validation des types, manquants et doublons
│   │   ├── prepare_data.py         # Schémas cibles Spark et échantillons standardisés
│   │   └── utils.py                # Journalisation, hachage et utilitaires JSON/fichiers
│   ├── spark_processing/           # Phase 2 : traitement distribué Apache Spark
│   │   ├── __init__.py
│   │   ├── config.py               # Paramètres Spark locaux, chemins Parquet et Hive/Derby
│   │   ├── spark_session.py        # Découverte SPARK_HOME/JAVA_HOME et SparkSession UTC/Hive
│   │   ├── schemas.py              # Conversion des contrats JSON en StructType PySpark
│   │   ├── ingestion.py            # Ingestion CSV, validation, déduplication et Parquet
│   │   ├── tariffs.py              # Parquet Tariffs 2013 et enrichissement ToU 2013
│   │   ├── analytics.py            # Requêtes Spark SQL et graphiques exploratoires
│   │   ├── rdd_analytics.py        # Traitement distribué par RDD (map, filter, flatMap, reduceByKey)
│   │   ├── database.py             # Création et vérification de la base Spark SQL 'energypulse'
│   │   └── pipeline.py             # Orchestration CLI complète de la Phase 2
│   └── phase3_analytics/           # Phase 3 : MLlib, GraphFrames, Streaming & Décisionnel
│       ├── __init__.py
│       ├── config.py               # Chemins Phase 3, modèles MLlib et seuils analytiques
│       ├── advanced_energy.py      # Profils compteurs (5 566), saisons & élasticité ToU 2013
│       ├── anomaly_detection.py    # Z-score statistique + Clustering Spark MLlib KMeans
│       ├── forecasting.py          # Prévision horaire Spark MLlib (RandomForest vs GBT)
│       ├── graph_analytics.py      # Graphe de similarité GraphFrames (PageRank, CC, LPA, Motifs)
│       ├── streaming_sim.py        # Simulation temps réel Spark Structured Streaming
│       └── pipeline.py             # Orchestration Phase 3, figures et rapport Markdown
├── app/
│   └── streamlit_app.py            # Tableau de bord décisionnel interactif (Streamlit + Plotly)
├── scripts/
│   └── verify_database.py          # Vérification en lecture seule de la base 'energypulse'
├── reports/
│   ├── data_quality/               # Rapports Phase 1 (JSON/Markdown, CSV, graphiques)
│   ├── spark_processing/           # Rapports Phase 2 (Spark SQL, base 'energypulse', captures)
│   └── phase3/                     # Rapports Phase 3, figures, captures Streamlit et LaTeX/PDF
├── tests/
│   ├── test_data_ingestion.py      # Tests Phase 1 (pytest)
│   ├── test_spark_processing.py    # Tests Phase 2 Parquet & Spark SQL (pytest)
│   ├── test_rdd_and_database.py    # Tests Spark RDD et persistance base 'energypulse' (pytest)
│   └── test_phase3_analytics.py    # Tests Phase 3 MLlib, GraphFrames, Streaming & UI (pytest)
├── requirements.txt
├── .gitignore
└── README.md
```

## 5. Configuration de l'environnement (Windows PowerShell)

L'environnement utilise **Python 3.12** dans un environnement virtuel dédié (`.venv`) :

```powershell
# Créer et activer l'environnement virtuel
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1

# Mettre à jour pip et installer les dépendances
python -m pip install --upgrade pip
pip install -r requirements.txt

# Enregistrer le noyau Jupyter du projet
python -m ipykernel install --user --name energypulse --display-name "Python (EnergyPulse)"
```

## 6. Exécution des scripts d'ingestion et de contrôle qualité

Tous les modules sont exécutables en ligne de commande depuis la racine du projet :

```powershell
# 1. Extraire les 168 CSV et copier Tariffs.xlsx vers data/raw/
.\.venv\Scripts\python.exe -m src.data_ingestion.extract

# 2. Inspecter le classeur Tariffs.xlsx
.\.venv\Scripts\python.exe -m src.data_ingestion.inspect_tariffs

# 3. Inspecter les 168 CSV par chunks (option --max-files N disponible pour un test rapide)
.\.venv\Scripts\python.exe -m src.data_ingestion.inspect_consumption --workers 4

# 4. Générer le rapport d'évaluation de la qualité des données
.\.venv\Scripts\python.exe -m src.data_ingestion.data_quality

# 5. Exporter les schémas cibles et préparer les échantillons standardisés
.\.venv\Scripts\python.exe -m src.data_ingestion.prepare_data

# 6. Exécuter les tests automatisés
.\.venv\Scripts\python.exe -m pytest -v
```

## 7. Ouverture et exécution du notebook Jupyter

```powershell
.\.venv\Scripts\python.exe -m jupyter notebook notebooks/01_data_exploration.ipynb
```

Sélectionnez le noyau **Python (EnergyPulse)** si nécessaire, puis exécutez les cellules séquentiellement (*Run All*). Pour ré-exécuter le notebook en ligne de commande :

```powershell
.\.venv\Scripts\python.exe -m jupyter nbconvert --to notebook --execute --inplace notebooks/01_data_exploration.ipynb --ExecutePreprocessor.kernel_name=energypulse
```

## 8. Résultats réels observés sur le jeu de données

### 8.1 Consommation électrique (`data/raw/consumption/`)

- **Nombre de fichiers CSV :** 168 fichiers (`LCL-June2015v2_0.csv` à `LCL-June2015v2_167.csv`), taille totale décompressée : **7,96 Go** (8 542 826 421 octets).
- **Nombre total d'enregistrements :** **167 932 474** lignes de mesures (1 000 000 lignes pour les fichiers 0 à 166, et 932 474 lignes pour `LCL-June2015v2_167.csv`).
- **Structure réelle vérifiée :** Tous les 168 fichiers partagent exactement les **4 colonnes** suivantes :
  - `LCLid` (identifiant compteur au format `MACxxxxxx`)
  - `stdorToU` (`Std` : 79,8825 %, `ToU` : 20,1175 %)
  - `DateTime` (`2011-11-23T09:00:00` → `2014-02-28T00:00:00`)
  - `KWH/hh (per half hour) ` *(présence d'un espace final dans l'en-tête et d'espaces autour des valeurs numériques)*
- **Écart constaté par rapport au schéma prévisionnel du rapport :** Les colonnes `Acorn` et `Acorn_grouped` ne sont pas présentes dans ces 168 fichiers CSV partitionnés.
- **En-têtes répétés :** Chaque fichier contient sa propre ligne d'en-tête en ligne 1 (168 lignes d'en-tête au total) ; aucune ligne d'en-tête répétée à l'intérieur des corps de fichiers (`0`).
- **Compteurs distincts :** **5 566** identifiants `LCLid` distincts, dont **167** compteurs répartis à cheval entre deux fichiers CSV consécutifs.
- **Statistiques `KWH/hh` :**
  - Mesures numériques valides : **167 926 914**
  - Somme cumulée : **35 560 708,67 kWh**
  - Moyenne : **0,211763 kWh**, écart-type : **0,297259 kWh**, min : **0,0 kWh**, max : **10,761 kWh**
  - Quantiles (échantillon régulier pas 100) : Q25 = `0,058`, Médiane = `0,117`, Q75 = `0,239`, P95 = `0,7468`, P99 = `1,490`

### 8.2 Qualité des données et doublons

- **Valeurs manquantes / non numériques :**
  - `LCLid`, `stdorToU`, `DateTime` : **0** valeur manquante ou invalide.
  - `KWH/hh (per half hour) ` : **5 560** valeurs manquantes (**0,003311 %**), toutes encodées par la chaîne littérale `'Null'` (0 chaîne vide, 0 autre valeur non numérique).
  - 12 fichiers dépassent légèrement le seuil statistique IQR de valeurs manquantes (`0,0041 %`), avec un maximum à `0,0044 %` (44 valeurs `'Null'`).
- **Valeurs négatives ou aberrantes :** **0** valeur négative (`< 0`), **0** valeur supérieure à 20 kWh/demi-heure.
- **Zéros légitimes (`0.0 kWh`) :** **2 002 920** enregistrements (**1,1927 %** des mesures valides), explicitement conservés comme mesures valides.
- **Doublons :**
  - **115 453** doublons exacts intra-fichier (**0,06875 %**), répartis sur l'ensemble des 168 fichiers.
  - **115 453** doublons sur la clé `(LCLid, DateTime)`, avec **0** conflit de valeur de consommation.

### 8.3 Fichier complémentaire `Tariffs.xlsx`

- **Feuilles :** `Sheet1` (17 520 lignes × 2 colonnes : `TariffDateTime`, `Tariff`), `Sheet2` et `Sheet3` (vides).
- **Couverture et intégrité :** Grille complète de 30 minutes du `2013-01-01 00:00:00` au `2013-12-31 23:30:00`, **0** valeur manquante, **0** doublon.
- **Catégories tarifaires :** `Normal` (15 072 soit 86,03 %), `Low` (1 660 soit 9,47 %), `High` (788 soit 4,50 %).
- **Limitation de rapprochement :** Ce fichier ne couvre que 2013 et s'applique conceptuellement aux compteurs `ToU` ; il ne peut donc pas être joint globalement aux années 2011, 2012 et 2014 sans filtrage explicite.

## 9. Phase 2 — Traitement distribué avec Apache Spark (`feature/phase-2-spark`)

### 9.1 Environnement Apache Spark réutilisé

La Phase 2 réutilise directement l'installation locale existante sans réinstallation :
- **Apache Spark :** `3.5.8` (`SPARK_HOME=C:\Spark\spark-3.5.8-bin-hadoop3`)
- **Java :** OpenJDK `11.0.0.2` (`JAVA_HOME=C:\Program Files\Java\jdk-11`)
- **Hadoop Windows (`winutils`) :** `HADOOP_HOME=C:\hadoop\hadoop-3.2.0`
- **Python :** `3.11.14` dans `.venv` (compatibilité validée avec les workers PySpark 3.5.8 sous Windows ; Python 3.13+ provoque `WinError 10038` dans `socket.py`).
- **Configuration Spark :** `local[*]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=128`, compression Parquet `snappy`, fuseau horaire `UTC`.

### 9.2 Exécution du pipeline Phase 2

```powershell
# Exécuter le pipeline Spark complet sur les 168 CSV
.\.venv\Scripts\python.exe -m src.spark_processing.pipeline

# Optionnel : ré-exécuter uniquement les requêtes Spark SQL sur le Parquet existant
.\.venv\Scripts\python.exe -m src.spark_processing.pipeline --skip-parquet

# Exécuter l'ensemble des tests (Phase 1 + Phase 2)
.\.venv\Scripts\python.exe -m pytest -v

# Ouvrir ou exécuter le notebook Phase 2
.\.venv\Scripts\python.exe -m jupyter notebook notebooks/02_spark_processing.ipynb

# Enregistrer et vérifier la base Spark SQL persistante 'energypulse'
.\.venv\Scripts\python.exe -m src.spark_processing.database

# Ouvrir le notebook de démonstration Spark RDD
.\.venv\Scripts\python.exe -m jupyter notebook notebooks/03_rdd_processing.ipynb
```

### 9.4 Améliorations complémentaires (`feature/rdd-spark-database`)

1. **Traitement distribué par Spark RDD ([notebooks/03_rdd_processing.ipynb](notebooks/03_rdd_processing.ipynb) & [src/spark_processing/rdd_analytics.py](src/spark_processing/rdd_analytics.py)) :**
   - Création d'un RDD à partir d'une tranche représentative de `energypulse.consumption` (janvier 2013, `lcl_id <= 'MAC000030'`, `42 381` mesures dont `2 008` zéros légitimes sur `29` compteurs).
   - Démonstration complète de `map`, `filter`, `flatMap` (`84 762` paires étiquetées `METER:`/`TARIFF:`), `reduceByKey`, `mapValues`, et actions `count`, `take`, `collect` (uniquement sur les agrégats finaux).
   - Validation croisée exacte avec l'API DataFrame : écart maximal de `0,00000000 kWh`.

2. **Base de données Spark SQL persistante `energypulse` ([src/spark_processing/database.py](src/spark_processing/database.py) & [reports/spark_processing/spark_database_report.md](reports/spark_processing/spark_database_report.md)) :**
   - Metastore Hive embarqué Apache Derby (`data/processed/spark_metastore_db`, `enableHiveSupport()`) permettant la persistance inter-sessions sans duplication de fichiers Parquet.
   - Trois tables externes enregistrées sur les données Parquet existantes :
     - `energypulse.consumption` (`EXTERNAL`, partitionnée par `year, month` — 28 partitions, `167 817 021` lignes)
     - `energypulse.tariffs_2013` (`EXTERNAL`, `17 520` intervalles)
     - `energypulse.consumption_tou_2013` (`EXTERNAL`, partitionnée par `month` — 12 partitions, `18 879 442` lignes)
   - Persistance vérifiée dans une nouvelle `SparkSession` indépendante (voir [data/metadata/spark_database_manifest.json](data/metadata/spark_database_manifest.json)).

### 9.3 Résultats réels obtenus sous Apache Spark

- **Ingestion et validation (168 CSV) :** `167 932 474` lignes lues, `0` ligne rejetée en quarantaine, `5 560` valeurs `'Null'` préservées en `NULL`, `2 002 920` zéros légitimes (`0.0 kWh`) conservés pré-déduplication.
- **Déduplication distribuée sur `(lcl_id, measured_at)` :** `115 453` doublons supprimés (`0,06875 %`), **`0` clé conflictuelle**, aboutissant à **`167 817 021` mesures uniques** sur **5 566 compteurs**.
- **Stockage Parquet partitionné (`year`, `month`) :** **`566,17 Mo`** répartis sur **28 fichiers Parquet** (28 partitions de `2011-11` à `2014-02`), soit un taux de compression d'environ **14,4×** par rapport aux 7,96 Go CSV bruts.
- **Indicateurs Spark SQL globaux :**
  - Consommation totale cumulée dédupliquée : **`35 539 823,31 kWh`** (moyenne : **`0,211784 kWh`**, écart-type : **`0,297246 kWh`**, max : **`10,761 kWh`**)
  - Zéros légitimes dédupliqués : **`2 001 552`**
  - Quantiles approximatifs : `Q25=0,058`, `Médiane=0,117`, `Q75=0,239`, `P95=0,747`, `P99=1,490`
- **Enrichissement tarifaire 2013 (`ToU` uniquement) :**
  - `Tariffs.xlsx` (`tariffs_2013_parquet`) : `17 520` intervalles (`103,36 Ko`).
  - Mesures `ToU` 2013 filtrées : **`18 879 442`** (`61,62 Mo` en Parquet partitionné par `month`), sur **1 117 compteurs**.
  - Correspondance : **`18 879 437`** appariées (`99,999974 %`) ; **`5`** mesures `NULL` hors grille horaire (`:33:01`, `:23:02`, `:54:31`, `:24:09`) conservées via *left join* comme `UNMATCHED`.
  - Consommation `ToU` 2013 par période tarifaire : `Normal` (`84,7832 %`, moy. `0,193927 kWh`), `Low` (`10,0559 %`, moy. `0,208968 kWh`), `High` (`5,161 %`, moy. `0,225607 kWh`).

## 10. Phase 3 — Analyses Avancées, MLlib, GraphFrames, Streaming & Streamlit (`feature/phase-3-advanced-analytics`)

### 10.1 Exécution du pipeline Phase 3 et du tableau de bord

```powershell
# Exécuter le pipeline complet Phase 3 (analyses avancées, MLlib, GraphFrames, Streaming)
.\.venv\Scripts\python.exe -m src.phase3_analytics.pipeline

# Lancer l'application décisionnelle interactive Streamlit
.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py

# Vérifier la base persistante 'energypulse' en lecture seule
.\.venv\Scripts\python.exe scripts/verify_database.py

# Exécuter les tests Phase 3
.\.venv\Scripts\python.exe -m pytest -v tests/test_phase3_analytics.py
```

### 10.2 Résultats réels obtenus en Phase 3

- **Analyses avancées (`advanced_energy.py`) :** `5 566` compteurs profilés (`Q25 = 0,112134`, `Médiane = 0,173580`, `Q75 = 0,267137 kWh/30 min`), `1 658` agrégats journaliers et décomposition saisonnière complète (Hiver `0,2558 kWh` vs Été `0,1731 kWh` sur `Std`).
- **Élasticité tarifaire 2013 (`ToU` vs `Std`) :** réduction de **`-12,54 %`** sur la tranche `High` (`0,225607` vs `0,257945 kWh`), **`-8,52 %`** sur `Normal`, et **`-3,39 %`** sur `Low`.
- **Détection d'anomalies (`anomaly_detection.py`) :** `449 752` événements ponctuels (`Z-score >= 4,0` et `kwh >= 1,5`) sur `4 250` compteurs (signal à examiner) ; clustering Spark MLlib `KMeans` (`k=4`, `5 559` compteurs, `Silhouette = 0,2547`, `279` profils atypiques `> P95`).
- **Prévision horaire Spark MLlib (`forecasting.py`) :** séparation chronologique stricte `< 2013-11-01` (`33 194 h`) / `>= 2013-11-01` (`5 714 h`) ; **`GBTRegressor`** retenu (`RMSE = 0,009707`, `MAE = 0,007147`, **`R² = 0,98515`**) devant `RandomForestRegressor` (`R² = 0,98318`).
- **Analyse de graphe (`graph_analytics.py` — `GraphFrames 0.8.3`) :** `240` nœuds (`120 Std` + `120 ToU`), `1 534` arêtes orientées (`767` paires, similarité cosinus `>= 0,975`), `22` composantes connexes, `43` communautés LPA, `383` paires comportementales inter-tarifs `Std ↔ ToU`, top PageRank `MAC000021` (`2,22604`).
- **Simulation temps réel (`streaming_sim.py` — Spark Structured Streaming) :** rejeu de `2013-01-15` en `12` micro-lots CSV (`5 759` événements, `48` fenêtres 1h, `65` alertes `>= 2,0 kWh`).
- **Tableau de bord & rapport final :** [app/streamlit_app.py](app/streamlit_app.py) (7 onglets interactifs), captures réelles dans [reports/phase3/screenshots/](reports/phase3/screenshots/), et rapport LaTeX/PDF dans [reports/phase3/EnergyPulse_Phase3_Rapport.tex](reports/phase3/EnergyPulse_Phase3_Rapport.tex).
