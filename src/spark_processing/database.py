"""Persistent Spark SQL database and external Parquet table registration."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.data_ingestion.utils import get_logger, save_json

from .config import SparkProcessingConfig, get_spark_config
from .spark_session import ensure_pyspark_on_path, managed_spark_session

ensure_pyspark_on_path()

from pyspark.sql import SparkSession  # noqa: E402

logger = get_logger("energypulse.database")

DATABASE_NAME = "energypulse"


def register_energypulse_database(
    spark: SparkSession,
    config: SparkProcessingConfig | None = None,
) -> dict[str, Any]:
    """Create the persistent ``energypulse`` Spark SQL database and register Parquet tables.

    Uses external ``LOCATION`` clauses pointing directly to existing validated Parquet
    directories so zero large Parquet files are duplicated.
    """
    cfg = config or get_spark_config()

    for required_dir in (
        cfg.parquet_consumption_dir,
        cfg.parquet_tariffs_dir,
        cfg.parquet_tou_2013_enriched_dir,
    ):
        if not required_dir.exists():
            raise FileNotFoundError(
                f"Required Parquet dataset directory not found: {required_dir}"
            )

    loc_consumption = cfg.parquet_consumption_dir.resolve().as_uri()
    loc_tariffs = cfg.parquet_tariffs_dir.resolve().as_uri()
    loc_tou_2013 = cfg.parquet_tou_2013_enriched_dir.resolve().as_uri()

    spark.sql(
        f"""
        CREATE DATABASE IF NOT EXISTS {DATABASE_NAME}
        COMMENT 'Base analytique persistante EnergyPulse (Low Carbon London)'
        """
    )
    spark.sql(f"USE {DATABASE_NAME}")

    # 1. Main partitioned consumption table
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DATABASE_NAME}.consumption (
            lcl_id STRING,
            tariff_type STRING,
            measured_at TIMESTAMP,
            kwh_hh DOUBLE,
            year INT,
            month INT
        )
        USING PARQUET
        PARTITIONED BY (year, month)
        LOCATION '{loc_consumption}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {DATABASE_NAME}.consumption")

    # 2. 2013 Time-of-Use tariffs reference table
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DATABASE_NAME}.tariffs_2013 (
            tariff_datetime TIMESTAMP,
            tariff_period STRING
        )
        USING PARQUET
        LOCATION '{loc_tariffs}'
        """
    )

    # 3. Enriched 2013 ToU consumption table partitioned by month
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DATABASE_NAME}.consumption_tou_2013 (
            lcl_id STRING,
            tariff_type STRING,
            measured_at TIMESTAMP,
            kwh_hh DOUBLE,
            tariff_period STRING,
            year INT,
            month INT
        )
        USING PARQUET
        PARTITIONED BY (month)
        LOCATION '{loc_tou_2013}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {DATABASE_NAME}.consumption_tou_2013")

    tables = [t.name for t in spark.catalog.listTables(DATABASE_NAME)]
    consumption_partitions = spark.sql(
        f"SHOW PARTITIONS {DATABASE_NAME}.consumption"
    ).count()
    tou_partitions = spark.sql(
        f"SHOW PARTITIONS {DATABASE_NAME}.consumption_tou_2013"
    ).count()

    logger.info(
        "Registered persistent database '%s' with tables=%s (consumption partitions=%d, tou_2013 partitions=%d)",
        DATABASE_NAME,
        tables,
        consumption_partitions,
        tou_partitions,
    )
    return {
        "database": DATABASE_NAME,
        "tables": sorted(tables),
        "locations": {
            "consumption": loc_consumption,
            "tariffs_2013": loc_tariffs,
            "consumption_tou_2013": loc_tou_2013,
        },
        "partition_counts": {
            "consumption": int(consumption_partitions),
            "consumption_tou_2013": int(tou_partitions),
        },
    }


def query_energypulse_database(spark: SparkSession) -> dict[str, Any]:
    """Execute representative SQL queries against the persistent ``energypulse`` tables."""
    databases = [db.name for db in spark.catalog.listDatabases()]
    tables = [
        {"name": t.name, "tableType": t.tableType, "isTemporary": t.isTemporary}
        for t in spark.catalog.listTables(DATABASE_NAME)
    ]

    cons_summary = (
        spark.sql(
            f"""
            SELECT
                COUNT(*) AS total_records,
                COUNT(DISTINCT lcl_id) AS distinct_meters,
                ROUND(SUM(kwh_hh), 2) AS total_kwh,
                ROUND(AVG(kwh_hh), 6) AS mean_kwh
            FROM {DATABASE_NAME}.consumption
            """
        )
        .collect()[0]
        .asDict()
    )

    tariffs_summary = [
        r.asDict()
        for r in spark.sql(
            f"""
            SELECT tariff_period, COUNT(*) AS interval_count
            FROM {DATABASE_NAME}.tariffs_2013
            GROUP BY tariff_period
            ORDER BY interval_count DESC
            """
        ).collect()
    ]

    tou_summary = [
        r.asDict()
        for r in spark.sql(
            f"""
            SELECT
                COALESCE(tariff_period, 'UNMATCHED') AS tariff_period,
                COUNT(*) AS record_count,
                ROUND(SUM(kwh_hh), 2) AS total_kwh,
                ROUND(AVG(kwh_hh), 6) AS mean_kwh
            FROM {DATABASE_NAME}.consumption_tou_2013
            GROUP BY COALESCE(tariff_period, 'UNMATCHED')
            ORDER BY mean_kwh DESC
            """
        ).collect()
    ]

    # Representative cross-table SQL join on 2013 Std vs ToU using tariffs_2013
    yearly_2013_join = [
        r.asDict()
        for r in spark.sql(
            f"""
            SELECT
                c.tariff_type,
                COALESCE(t.tariff_period, 'UNMATCHED') AS tariff_period,
                COUNT(*) AS record_count,
                ROUND(AVG(c.kwh_hh), 6) AS mean_kwh
            FROM {DATABASE_NAME}.consumption AS c
            LEFT JOIN {DATABASE_NAME}.tariffs_2013 AS t
                ON c.measured_at = t.tariff_datetime
            WHERE c.year = 2013 AND c.month = 1
            GROUP BY c.tariff_type, COALESCE(t.tariff_period, 'UNMATCHED')
            ORDER BY c.tariff_type, mean_kwh DESC
            """
        ).collect()
    ]

    return {
        "databases": databases,
        "tables": tables,
        "consumption_summary": cons_summary,
        "tariffs_2013_summary": tariffs_summary,
        "consumption_tou_2013_summary": tou_summary,
        "jan_2013_join_sample": yearly_2013_join,
    }


def _write_database_report(manifest: dict[str, Any], output_path: Path) -> None:
    """Write a French technical documentation file describing the persistent Spark SQL database."""
    reg = manifest["registration"]
    ver = manifest["cross_session_verification"]
    cons = ver["consumption_summary"]

    lines = [
        "# Architecture de la Base de Données Spark SQL (`energypulse`)",
        "",
        f"**Généré le (UTC) :** `{manifest['generated_at_utc']}`",
        "",
        "## 1. Architecture et persistance du catalogue",
        "",
        f"- **Base de données :** `{reg['database']}`",
        "- **Catalogue / Metastore :** Hive Metastore embarqué Apache Derby (`enableHiveSupport()`), stocké localement dans `data/processed/spark_metastore_db`.",
        "- **Entrepôt Spark (`spark.sql.warehouse.dir`) :** `data/processed/spark_warehouse`.",
        "- **Stratégie zéro duplication :** toutes les tables sont enregistrées comme **tables externes Parquet** pointant directement (`LOCATION`) vers les jeux de données validés et partitionnés produits en Phase 2.",
        "",
        "## 2. Tables enregistrées et relations",
        "",
        "| Table | Type | Partitionnement | Emplacement sous-jacent | Rôle analytique |",
        "|---|---|---|---|---|",
        f"| `energypulse.consumption` | `EXTERNAL` | `(year, month)` ({reg['partition_counts']['consumption']} partitions) | `data/processed/consumption_parquet` | Table de faits centrale des mesures dédupliquées (`lcl_id`, `tariff_type`, `measured_at`, `kwh_hh`) |",
        "| `energypulse.tariffs_2013` | `EXTERNAL` | Non partitionnée (`17 520` lignes) | `data/processed/tariffs_2013_parquet` | Table de référence des tranches tarifaires 2013 (`tariff_datetime`, `tariff_period`) |",
        f"| `energypulse.consumption_tou_2013` | `EXTERNAL` | `(month)` ({reg['partition_counts']['consumption_tou_2013']} partitions) | `data/processed/consumption_2013_tou_enriched_parquet` | Vue matérialisée Parquet des mesures `ToU` 2013 enrichies par jointure avec `tariffs_2013` |",
        "",
        "### Relations logiques entre tables",
        "- `energypulse.consumption.measured_at` ↔ `energypulse.tariffs_2013.tariff_datetime` : relation *(N, 1)* restreinte à l'année `2013` et principalement aux compteurs `tariff_type = 'ToU'`.",
        "- `energypulse.consumption_tou_2013` matérialise cette jointure pour les `18 879 442` mesures `ToU` de 2013 sans dupliquer le jeu complet de 167,8 millions de lignes.",
        "",
        "## 3. Vérification de persistance inter-sessions",
        "",
        f"- **Bases visibles dans une nouvelle `SparkSession` :** `{', '.join(ver['databases'])}`",
        f"- **Total mesuré sur `energypulse.consumption` :** `{cons['total_records']:,}` lignes, `{cons['distinct_meters']:,}` compteurs, `{cons['total_kwh']:,.2f}` kWh (`moyenne = {cons['mean_kwh']} kWh`)".replace(",", " "),
        "",
        "### Synthèse `energypulse.consumption_tou_2013`",
        "",
        "| Période tarifaire | Enregistrements | Total (kWh) | Moyenne (kWh) |",
        "|---|---|---|---|",
    ]
    for row in ver["consumption_tou_2013_summary"]:
        tot = f"{row['total_kwh']:,.2f}".replace(",", " ") if row["total_kwh"] is not None else "N/A"
        mean_v = str(row["mean_kwh"]) if row["mean_kwh"] is not None else "N/A"
        cnt = f"{row['record_count']:,}".replace(",", " ")
        lines.append(f"| `{row['tariff_period']}` | {cnt} | {tot} | {mean_v} |")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def setup_and_verify_database(
    config: SparkProcessingConfig | None = None,
) -> dict[str, Any]:
    """Register the ``energypulse`` database in session 1 and verify persistence in session 2."""
    cfg = config or get_spark_config()

    with managed_spark_session(
        config=cfg,
        app_name="EnergyPulse-DB-Register",
        enable_hive=True,
    ) as spark1:
        reg_info = register_energypulse_database(spark1, config=cfg)

    with managed_spark_session(
        config=cfg,
        app_name="EnergyPulse-DB-Verify",
        enable_hive=True,
    ) as spark2:
        ver_info = query_energypulse_database(spark2)

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "registration": reg_info,
        "cross_session_verification": ver_info,
    }
    save_json(manifest, cfg.metadata_dir / "spark_database_manifest.json")
    _write_database_report(manifest, cfg.phase2_reports_dir / "spark_database_report.md")
    logger.info("Cross-session verification of database '%s' succeeded.", DATABASE_NAME)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Register and verify persistent 'energypulse' Spark SQL database."
    )
    parser.parse_args()
    setup_and_verify_database()


if __name__ == "__main__":
    main()
