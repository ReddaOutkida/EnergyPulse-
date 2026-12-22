# Rapport Technique Phase 2 — Traitement Distribué sous Apache Spark

**Généré le (UTC) :** `2026-12-22T21:10:04.034193+00:00`

## 1. Environnement Spark validé

- **Apache Spark :** `3.5.8` (`local[*]`)
- **Java :** `JAVA_HOME=C:\Program Files\Java\jdk-11`
- **Hadoop :** `HADOOP_HOME=C:\hadoop\hadoop-3.2.0`
- **Python :** `3.11.14` (`C:\Users\user\Desktop\EnergyPulse\.venv\Scripts\python.exe`)
- **Fuseau horaire Spark SQL :** `UTC`

## 2. Ingestion distribuée, validation de schéma et nettoyage

- **Fichiers CSV ingérés :** 168
- **Lignes brutes lues :** 167 932 474
- **En-têtes internes filtrés :** 0
- **Enregistrements valides avant déduplication :** 167 932 474
- **Enregistrements rejetés en quarantaine :** 0
- **Valeurs `kwh_hh` nulles (`'Null'` / vide) :** 5 560
- **Zéros légitimes (`0.0 kWh`) conservés :** 2 002 920
- **Valeurs suspectes (`> 20 kWh/30min`) signalées :** 0

## 3. Déduplication distribuée sur `(lcl_id, measured_at)` et export Parquet

- **Lignes valides avant déduplication :** 167 932 474
- **Lignes uniques après déduplication :** 167 817 021
- **Doublons supprimés :** 115 453 (0.06875%)
- **Clés avec valeurs conflictuelles :** 0
- **Dossier Parquet partitionné (`year`, `month`) :** `C:\Users\user\Desktop\EnergyPulse\data\processed\consumption_parquet`
- **Volume Parquet sur disque :** 566.17 MB (28 fichiers Parquet sur 28 partitions)

## 4. Enrichissement tarifaire 2013 (`ToU` uniquement)

- **Grille tarifaire 2013 (`Tariffs.xlsx`) :** 17 520 intervalles (103.36 KB)
- **Filtre strict appliqué :** `year == 2013 AND tariff_type == 'ToU'`
- **Mesures `ToU` 2013 enrichies :** 18 879 442 (correspondance : 99.999974%  non appariées : 5)
- **Compteurs `ToU` distincts en 2013 :** 1 117

## 5. Synthèse des résultats Spark SQL

- **Nombre total de mesures dédupliquées :** 167 817 021
- **Compteurs distincts :** 5 566
- **Plage temporelle :** `2011-11-23T10:00:00` → `2014-02-28T00:00:00`
- **Consommation totale cumulée :** 35 539 823.31 kWh
- **Moyenne :** 0.211784 kWh | **Écart-type :** 0.297246 kWh
- **Quantiles approximatifs :** Q25=0.058, Médiane=0.117, Q75=0.239, P95=0.747, P99=1.49

### Comparaison `Std` vs `ToU` (2013)

| Type tarif | Enregistrements | Compteurs | Total (kWh) | Moyenne (kWh) | Écart-type |
|---|---|---|---|---|---|
| `Std` | 74 144 787 | 4 411 | 15 900 694.49 | 0.214455 | 0.30291 |
| `ToU` | 18 879 442 | 1 117 | 3 715 044.13 | 0.196777 | 0.268667 |

### Analyse des périodes tarifaires `ToU` en 2013

| Période tarifaire | Enregistrements | Total (kWh) | Part (%) | Moyenne (kWh) | Écart-type |
|---|---|---|---|---|---|
| `High` | 849 851 | 191 732.41 | 5.161% | 0.225607 | 0.293696 |
| `Low` | 1 787 739 | 373 580.21 | 10.0559% | 0.208968 | 0.294983 |
| `Normal` | 16 241 847 | 3 149 731.51 | 84.7832% | 0.193927 | 0.264093 |
| `UNMATCHED` | 5 | N/A | N/A | N/A | N/A |

## 6. Temps d'exécution et stockage

- **Validation & métriques pré-déduplication :** 175.23 s
- **Déduplication & écriture Parquet :** 673.51 s
- **Tarifs & enrichissement 2013 `ToU` :** 27.19 s
- **Analyses Spark SQL & graphiques :** 160.44 s
- **Durée totale :** 1041.79 s

## 7. Améliorations complémentaires : Spark RDD et Base Spark SQL `energypulse`

### 7.1 Démonstration Spark RDD (`notebooks/03_rdd_processing.ipynb`)

- **Tranche représentative (`energypulse.consumption`, janvier 2013, `lcl_id <= 'MAC000030'`) :** `42 381` mesures (`2 008` zéros légitimes) sur `29` compteurs distincts.
- **Chaîne RDD :** `df.rdd` → `map` (projection en tuples légers) → `filter` (exclusion des `NULL`, conservation des zéros) → `flatMap` (`84 762` paires étiquetées `METER:` et `TARIFF:`) → `reduceByKey` → `mapValues` (total, compteur de relevés, moyenne kWh).
- **Actions :** `count`, `take(5)` et `collect` exclusivement sur les résultats agrégés (`29` compteurs et `2` tarifs).
- **Validation croisée :** écart maximal de `0.00000000 kWh` par rapport à `DataFrame.groupBy("lcl_id")`.

### 7.2 Base de données Spark SQL persistante `energypulse`

- **Metastore :** Apache Derby embarqué (`data/processed/spark_metastore_db`, `enableHiveSupport()`), zéro duplication des fichiers Parquet.
- **Tables externes enregistrées :**
  - `energypulse.consumption` (`EXTERNAL`, partitionnée par `year, month`, 28 partitions, `167 817 021` lignes).
  - `energypulse.tariffs_2013` (`EXTERNAL`, `17 520` lignes).
  - `energypulse.consumption_tou_2013` (`EXTERNAL`, partitionnée par `month`, 12 partitions, `18 879 442` lignes).
- **Vérification inter-sessions :** base et tables redécouvertes et requêtées avec succès dans une nouvelle `SparkSession` (`data/metadata/spark_database_manifest.json` et `reports/spark_processing/spark_database_report.md`).
