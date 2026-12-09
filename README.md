# EnergyPulse — Phase 1 : Gestion et Importation des Données

**Module académique :** Processus Décisionnel Big Data — EMSI Marrakech (2026–2027)  
**Encadrante :** Pr. BENHADDI Meriem  
**Réalisé par :** ETTAOUSSI Nouhaila & OUTKIDA Redda & STEVEN Kabre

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
│   ├── processed/                  # Échantillons standardisés et tarifs 2013 nettoyés
│   └── metadata/                   # Inventaires, manifestes et contrats de schéma JSON
├── notebooks/
│   └── 01_data_exploration.ipynb   # Notebook d'exploration et de validation exécuté
├── src/
│   └── data_ingestion/
│       ├── __init__.py
│       ├── config.py               # Configuration centralisée des chemins et paramètres
│       ├── extract.py              # Extraction et vérification d'intégrité ZIP / XLSX
│       ├── inspect_consumption.py  # Inspection par chunks des 168 CSV
│       ├── inspect_tariffs.py      # Inspection OpenPyXL / Pandas de Tariffs.xlsx
│       ├── data_quality.py         # Validation des types, manquants et doublons
│       ├── prepare_data.py         # Schémas cibles Spark et échantillons standardisés
│       └── utils.py                # Journalisation, hachage et utilitaires JSON/fichiers
├── reports/
│   └── data_quality/               # Rapports JSON/Markdown, métriques CSV et graphiques
├── tests/
│   └── test_data_ingestion.py      # Suite de tests unitaires et d'intégration (pytest)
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

## 9. Limites et travaux restants (Phases suivantes)

- **Limites actuelles :**
  - Absence des attributs socio-économiques `Acorn` / `Acorn_grouped` dans les 168 CSV fournis (nécessitant soit l'ajout ultérieur d'un fichier de métadonnées foyers, soit l'adaptation des analyses de profils de la section 3.1.5).
  - Les doublons inter-fichiers éventuels sur les 167 compteurs partagés entre fichiers consécutifs ainsi que la déduplication complète seront exécutés lors de l'ingestion distribuée sous Apache Spark.
- **Prochaines étapes prévues par le rapport :**
  1. Ingestion distribuée des 168 CSV et écriture au format Parquet partitionné avec PySpark (RDD / DataFrames) et déduplication sur `(lcl_id, measured_at)`.
  2. Analyses globales, par compteur, temporelles et tarifaires (2013 `ToU` vs `Std`) via Spark SQL.
  3. Détection d'anomalies et prédiction de la consommation avec Spark MLlib.
  4. Simulation de flux temps réel via Spark Structured Streaming et tableau de bord interactif Streamlit.
