# Architecture de la Base de Données Spark SQL (`energypulse`)

**Généré le (UTC) :** `2026-12-22T23:13:02.979536+00:00`

## 1. Architecture et persistance du catalogue

- **Base de données :** `energypulse`
- **Catalogue / Metastore :** Hive Metastore embarqué Apache Derby (`enableHiveSupport()`), stocké localement dans `data/processed/spark_metastore_db`.
- **Entrepôt Spark (`spark.sql.warehouse.dir`) :** `data/processed/spark_warehouse`.
- **Stratégie zéro duplication :** toutes les tables sont enregistrées comme **tables externes Parquet** pointant directement (`LOCATION`) vers les jeux de données validés et partitionnés produits en Phase 2.

## 2. Tables enregistrées et relations

| Table | Type | Partitionnement | Emplacement sous-jacent | Rôle analytique |
|---|---|---|---|---|
| `energypulse.consumption` | `EXTERNAL` | `(year, month)` (28 partitions) | `data/processed/consumption_parquet` | Table de faits centrale des mesures dédupliquées (`lcl_id`, `tariff_type`, `measured_at`, `kwh_hh`) |
| `energypulse.tariffs_2013` | `EXTERNAL` | Non partitionnée (`17 520` lignes) | `data/processed/tariffs_2013_parquet` | Table de référence des tranches tarifaires 2013 (`tariff_datetime`, `tariff_period`) |
| `energypulse.consumption_tou_2013` | `EXTERNAL` | `(month)` (12 partitions) | `data/processed/consumption_2013_tou_enriched_parquet` | Vue matérialisée Parquet des mesures `ToU` 2013 enrichies par jointure avec `tariffs_2013` |

### Relations logiques entre tables
- `energypulse.consumption.measured_at` ↔ `energypulse.tariffs_2013.tariff_datetime` : relation *(N, 1)* restreinte à l'année `2013` et principalement aux compteurs `tariff_type = 'ToU'`.
- `energypulse.consumption_tou_2013` matérialise cette jointure pour les `18 879 442` mesures `ToU` de 2013 sans dupliquer le jeu complet de 167,8 millions de lignes.

## 3. Vérification de persistance inter-sessions

- **Bases visibles dans une nouvelle `SparkSession` :** `default, energypulse`
- **Total mesuré sur `energypulse.consumption` :** `167 817 021` lignes  `5 566` compteurs  `35 539 823.31` kWh (`moyenne = 0.211784 kWh`)

### Synthèse `energypulse.consumption_tou_2013`

| Période tarifaire | Enregistrements | Total (kWh) | Moyenne (kWh) |
|---|---|---|---|
| `High` | 849 851 | 191 732.41 | 0.225607 |
| `Low` | 1 787 739 | 373 580.21 | 0.208968 |
| `Normal` | 16 241 847 | 3 149 731.51 | 0.193927 |
| `UNMATCHED` | 5 | N/A | N/A |
