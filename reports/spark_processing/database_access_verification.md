# Vérification d'Accès à la Base Spark SQL Persistante (`energypulse`)

**Date de vérification (UTC) :** `2026-12-23T20:50:22.977992+00:00`  
**Script réutilisable :** `scripts/verify_database.py`  
**Mode :** Lecture seule strict (aucune recréation, suppression ou modification)

## 1. Configuration Spark et Metastore Derby détectés

- **Python :** `3.11.14` (`C:\Users\user\Desktop\EnergyPulse\.venv\Scripts\python.exe`)
- **PySpark :** `3.5.8` (`SPARK_HOME=C:\Spark\spark-3.5.8-bin-hadoop3`)
- **Java :** `JAVA_HOME=C:\Program Files\Java\jdk-11`
- **Metastore Derby existant :** `C:\Users\user\Desktop\EnergyPulse\data\processed\spark_metastore_db`
- **Entrepôt Spark :** `C:\Users\user\Desktop\EnergyPulse\data\processed\spark_warehouse`

## 2. Bases disponibles et tables enregistrées (Session 1)

- **Bases détectées (`SHOW DATABASES`) :** `default, energypulse`
- **Tables dans `energypulse` (`SHOW TABLES IN energypulse`) :**

| Table | Type | Temporaire | Partitions | Fichiers Parquet | Volume Parquet | Emplacement local |
|---|---|---|---|---|---|---|
| `energypulse.consumption` | `EXTERNAL` | `False` | 28 | 28 | 566.17 MB | `C:\Users\user\Desktop\EnergyPulse\data\processed\consumption_parquet` (présent : `True`) |
| `energypulse.tariffs_2013` | `EXTERNAL` | `False` | Non partitionnée | 1 | 103.36 KB | `C:\Users\user\Desktop\EnergyPulse\data\processed\tariffs_2013_parquet` (présent : `True`) |
| `energypulse.consumption_tou_2013` | `EXTERNAL` | `False` | 12 | 12 | 61.62 MB | `C:\Users\user\Desktop\EnergyPulse\data\processed\consumption_2013_tou_enriched_parquet` (présent : `True`) |

## 3. Schémas vérifiés

### `energypulse.consumption`

| Colonne | Type Spark |
|---|---|
| `lcl_id` | `string` |
| `tariff_type` | `string` |
| `measured_at` | `timestamp` |
| `kwh_hh` | `double` |
| `year` | `int` |
| `month` | `int` |

### `energypulse.tariffs_2013`

| Colonne | Type Spark |
|---|---|
| `tariff_datetime` | `timestamp` |
| `tariff_period` | `string` |

### `energypulse.consumption_tou_2013`

| Colonne | Type Spark |
|---|---|
| `lcl_id` | `string` |
| `tariff_type` | `string` |
| `measured_at` | `timestamp` |
| `kwh_hh` | `double` |
| `tariff_period` | `string` |
| `year` | `int` |
| `month` | `int` |

## 4. Résultats des requêtes SQL en lecture seule

### 4.1 Volumétrie par table

| Table | Nombre de lignes |
|---|---|
| `energypulse.consumption` | 167 817 021 |
| `energypulse.tariffs_2013` | 17 520 |
| `energypulse.consumption_tou_2013` | 18 879 442 |

### 4.2 Indicateurs globaux sur `energypulse.consumption`

- **Total lignes :** 167 817 021
- **Compteurs distincts (`LCLid`) :** 5 566
- **Consommation totale :** 35 539 823.31 kWh
- **Consommation moyenne :** 0.211784 kWh / 30 min
- **Plage temporelle :** `2011-11-23T10:00:00` → `2014-02-28T00:00:00`

### 4.3 Exemples de lignes (`LIMIT 5`)

**`energypulse.consumption` :**

| `lcl_id` | `tariff_type` | `measured_at` | `kwh_hh` | `year` | `month` |
|---|---|---|---|---|---|
| `MAC005453` | `Std` | `2012-12-01T02:30:00` | 0.016 | 2012 | 12 |
| `MAC002631` | `Std` | `2012-12-06T11:00:00` | 0.031 | 2012 | 12 |
| `MAC005453` | `Std` | `2012-12-02T14:30:00` | 0.014 | 2012 | 12 |
| `MAC002631` | `Std` | `2012-12-07T09:30:00` | 0.604 | 2012 | 12 |
| `MAC005453` | `Std` | `2012-12-02T19:30:00` | 0.141 | 2012 | 12 |

**`energypulse.tariffs_2013` :**

| `tariff_datetime` | `tariff_period` |
|---|---|
| `2013-01-01T01:00:00` | `Normal` |
| `2013-01-01T01:30:00` | `Normal` |
| `2013-01-01T02:00:00` | `Normal` |
| `2013-01-01T02:30:00` | `Normal` |
| `2013-01-01T03:00:00` | `Normal` |

**`energypulse.consumption_tou_2013` :**

| `lcl_id` | `tariff_type` | `measured_at` | `kwh_hh` | `tariff_period` | `year` | `month` |
|---|---|---|---|---|---|---|
| `MAC001993` | `ToU` | `2013-05-01T17:00:00` | 0.068 | `Low` | 2013 | 5 |
| `MAC000384` | `ToU` | `2013-05-22T14:00:00` | 0.041 | `Normal` | 2013 | 5 |
| `MAC001993` | `ToU` | `2013-05-04T09:00:00` | 0.058 | `Normal` | 2013 | 5 |
| `MAC003916` | `ToU` | `2013-05-25T23:00:00` | 0.439 | `Normal` | 2013 | 5 |
| `MAC001993` | `ToU` | `2013-05-05T04:30:00` | 0.052 | `Normal` | 2013 | 5 |

### 4.4 Jointure en lecture seule sur échantillon (`consumption` × `tariffs_2013`, janvier 2013, `lcl_id <= 'MAC000010'`)

| `tariff_type` | `tariff_period` | Lignes échantillon | Total (kWh) | Moyenne (kWh) |
|---|---|---|---|---|
| `Std` | `High` | 480 | 154.16 | 0.321167 |
| `Std` | `Normal` | 10 128 | 3189.452 | 0.314914 |
| `Std` | `Low` | 1 296 | 397.039 | 0.306357 |
| `ToU` | `Low` | 162 | 21.17 | 0.130679 |
| `ToU` | `High` | 60 | 7.522 | 0.125367 |
| `ToU` | `Normal` | 1 266 | 151.232 | 0.119457 |

## 5. Vérification après fermeture et réouverture d'une nouvelle SparkSession (Session 2)

- **Bases visibles dans la Session 2 :** `default, energypulse`
- **Tables visibles dans `energypulse` :** `consumption, consumption_tou_2013, tariffs_2013`
- **Requête `SELECT COUNT(*) FROM energypulse.tariffs_2013` :** `17 520`
- **Requête `SELECT COUNT(*) FROM energypulse.consumption WHERE year=2013 AND month=1` :** `8 184 186`
- **Persistance inter-sessions confirmée :** `Oui`

## 6. Captures d'écran générées

Les captures visuelles des sorties réelles (rendues directement depuis la sortie console vérifiée) se trouvent dans `reports/spark_processing/screenshots/` :

![Base energypulse et tables](screenshots/01_databases_and_tables.png)

![Schémas et emplacements Parquet](screenshots/02_table_schemas_and_locations.png)

![Requêtes SQL et jointure échantillon](screenshots/03_sql_queries_and_join_sample.png)

![Persistance nouvelle SparkSession](screenshots/04_cross_session_persistence.png)

## 7. Observations techniques, erreurs rencontrées et solutions

- **Erreur de développement corrigée avant validation :** Lors du tout premier lancement du script `scripts/verify_database.py`, une erreur `NameError: name 'managed_spark_session' is not defined` est survenue suite à un oubli d'import depuis `src.spark_processing.spark_session`. L'import a été corrigé immédiatement et le script complet s'est exécuté avec le code de sortie `0`.
- **Verrouillage du metastore Apache Derby (`db.lck`) :** Le metastore embarqué Derby n'autorise qu'un seul processus JVM concurrent sur `data/processed/spark_metastore_db`. En démonstration devant le professeur, veillez à fermer proprement un notebook Spark (`stop_spark_session()`) avant de lancer `scripts/verify_database.py` dans un autre terminal afin d'éviter un conflit de verrou (`Another instance of Derby may have already booted the database`).
- **Avertissements bénins Spark/Hive :** Les messages `WARN HiveConf` (`hive.stats.*`) et `WARN ObjectStore` (`Version information not found`) proviennent de la configuration par défaut de Hive 2.3 embarqué dans Spark 3.5.8 et n'affectent en rien la lecture ni la persistance des tables.
