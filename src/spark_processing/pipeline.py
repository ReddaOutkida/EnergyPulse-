"""End-to-end Phase 2 Apache Spark orchestration pipeline for EnergyPulse."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import time
from typing import Any

from src.data_ingestion.utils import format_bytes, get_logger, save_json

from .analytics import run_spark_sql_analysis
from .config import SparkProcessingConfig, get_spark_config
from .ingestion import (
    check_available_disk_space,
    compute_pre_dedup_quality_metrics,
    deduplicate_and_write_parquet,
    ingest_raw_consumption,
    measure_directory_stats,
    standardize_and_validate_consumption,
)
from .spark_session import (
    ensure_phase2_directories,
    inspect_spark_environment,
    managed_spark_session,
)
from .tariffs import enrich_2013_tou_with_tariffs, load_and_write_tariffs_parquet

logger = get_logger("energypulse.phase2_pipeline")


def _write_phase2_markdown_report(manifest: dict[str, Any], output_path: Path) -> None:
    """Write a comprehensive French technical report for Phase 2 Spark processing."""
    env = manifest["environment"]
    pre = manifest.get("pre_dedup_quality_metrics", {})
    dedup = manifest.get("deduplication_and_parquet", {})
    tariffs = manifest.get("tariffs_parquet", {})
    enrichment = manifest.get("tou_2013_enrichment", {})
    sql = manifest.get("spark_sql_summary", {})
    kpis = sql.get("global_kpis", {})
    q = kpis.get("approx_quantiles", {})
    timings = manifest.get("timings_seconds", {})

    lines = [
        "# Rapport Technique Phase 2 — Traitement Distribué sous Apache Spark",
        "",
        f"**Généré le (UTC) :** `{manifest['generated_at_utc']}`",
        "",
        "## 1. Environnement Spark validé",
        "",
        f"- **Apache Spark :** `{manifest.get('spark_version', '3.5.8')}` (`{manifest.get('spark_master', 'local[*]')}`)",
        f"- **Java :** `JAVA_HOME={env.get('java_home', '')}`",
        f"- **Hadoop :** `HADOOP_HOME={env.get('hadoop_home', '')}`",
        f"- **Python :** `{env.get('python_version', '')}` (`{env.get('python_executable', '')}`)",
        f"- **Fuseau horaire Spark SQL :** `{manifest.get('session_timezone', 'UTC')}`",
        "",
        "## 2. Ingestion distribuée, validation de schéma et nettoyage",
        "",
        f"- **Fichiers CSV ingérés :** {manifest.get('csv_files_processed', 0)}",
        f"- **Lignes brutes lues :** {pre.get('total_raw_rows', 0):,}".replace(",", " "),
        f"- **En-têtes internes filtrés :** {pre.get('embedded_header_rows', 0):,}".replace(",", " "),
        f"- **Enregistrements valides avant déduplication :** {pre.get('valid_rows', 0):,}".replace(",", " "),
        f"- **Enregistrements rejetés en quarantaine :** {pre.get('invalid_rows', 0):,}".replace(",", " "),
        f"- **Valeurs `kwh_hh` nulles (`'Null'` / vide) :** {pre.get('missing_kwh_null_rows', 0):,}".replace(",", " "),
        f"- **Zéros légitimes (`0.0 kWh`) conservés :** {pre.get('zero_kwh_rows', 0):,}".replace(",", " "),
        f"- **Valeurs suspectes (`> 20 kWh/30min`) signalées :** {pre.get('high_outlier_rows', 0):,}".replace(",", " "),
        "",
        "## 3. Déduplication distribuée sur `(lcl_id, measured_at)` et export Parquet",
        "",
        f"- **Lignes valides avant déduplication :** {dedup.get('rows_before_dedup', 0):,}".replace(",", " "),
        f"- **Lignes uniques après déduplication :** {dedup.get('rows_after_dedup', 0):,}".replace(",", " "),
        f"- **Doublons supprimés :** {dedup.get('key_duplicates_removed', 0):,} ({dedup.get('dedup_rate_pct', 0.0)}%)".replace(",", " "),
        f"- **Clés avec valeurs conflictuelles :** {dedup.get('conflicting_keys_count', 0):,}".replace(",", " "),
        f"- **Dossier Parquet partitionné (`year`, `month`) :** `{dedup.get('parquet_dir', '')}`",
        f"- **Volume Parquet sur disque :** {dedup.get('parquet_stats', {}).get('size_human', 'N/A')} "
        f"({dedup.get('parquet_stats', {}).get('parquet_file_count', 0)} fichiers Parquet sur "
        f"{dedup.get('parquet_stats', {}).get('partition_leaf_count', 0)} partitions)",
        "",
        "## 4. Enrichissement tarifaire 2013 (`ToU` uniquement)",
        "",
        f"- **Grille tarifaire 2013 (`Tariffs.xlsx`) :** {tariffs.get('row_count', 0):,} intervalles ({tariffs.get('parquet_stats', {}).get('size_human', 'N/A')})".replace(",", " "),
        f"- **Filtre strict appliqué :** `{enrichment.get('filter_applied', '')}`",
        f"- **Mesures `ToU` 2013 enrichies :** {enrichment.get('tou_2013_total_rows', 0):,} "
        f"(correspondance : {enrichment.get('match_rate_pct', 0.0)}%, non appariées : {enrichment.get('unmatched_rows', 0):,})".replace(",", " "),
        f"- **Compteurs `ToU` distincts en 2013 :** {enrichment.get('distinct_tou_2013_meters', 0):,}".replace(",", " "),
        "",
        "## 5. Synthèse des résultats Spark SQL",
        "",
        f"- **Nombre total de mesures dédupliquées :** {kpis.get('total_records', 0):,}".replace(",", " "),
        f"- **Compteurs distincts :** {kpis.get('distinct_meters', 0):,}".replace(",", " "),
        f"- **Plage temporelle :** `{kpis.get('min_measured_at', '')}` → `{kpis.get('max_measured_at', '')}`",
        f"- **Consommation totale cumulée :** {kpis.get('total_kwh', 0):,.2f} kWh".replace(",", " "),
        f"- **Moyenne :** {kpis.get('mean_kwh', 0)} kWh | **Écart-type :** {kpis.get('stddev_kwh', 0)} kWh",
        f"- **Quantiles approximatifs :** Q25={q.get('q25')}, Médiane={q.get('q50_median')}, Q75={q.get('q75')}, P95={q.get('q95')}, P99={q.get('q99')}",
        "",
        "### Comparaison `Std` vs `ToU` (2013)",
        "",
        "| Type tarif | Enregistrements | Compteurs | Total (kWh) | Moyenne (kWh) | Écart-type |",
        "|---|---|---|---|---|---|",
    ]
    for row in sql.get("std_vs_tou_2013", []):
        lines.append(
            f"| `{row['tariff_type']}` | {row['record_count']:,} | {row['distinct_meters']:,} | "
            f"{row['total_kwh']:,.2f} | {row['mean_kwh']} | {row['stddev_kwh']} |".replace(",", " ")
        )

    lines.extend([
        "",
        "### Analyse des périodes tarifaires `ToU` en 2013",
        "",
        "| Période tarifaire | Enregistrements | Total (kWh) | Part (%) | Moyenne (kWh) | Écart-type |",
        "|---|---|---|---|---|---|",
    ])
    for row in sql.get("tou_2013_by_tariff_period", []):
        total_str = f"{row['total_kwh']:,.2f}".replace(",", " ") if row["total_kwh"] is not None else "N/A"
        pct_str = f"{row['pct_of_2013_tou_kwh']}%" if row["pct_of_2013_tou_kwh"] is not None else "N/A"
        mean_str = str(row["mean_kwh"]) if row["mean_kwh"] is not None else "N/A"
        std_str = str(row["stddev_kwh"]) if row["stddev_kwh"] is not None else "N/A"
        rec_str = f"{row['record_count']:,}".replace(",", " ")
        lines.append(
            f"| `{row['tariff_period']}` | {rec_str} | {total_str} | "
            f"{pct_str} | {mean_str} | {std_str} |"
        )

    lines.extend([
        "",
        "## 6. Temps d'exécution et stockage",
        "",
        f"- **Validation & métriques pré-déduplication :** {timings.get('ingestion_validation_seconds', 0)} s",
        f"- **Déduplication & écriture Parquet :** {timings.get('dedup_parquet_seconds', 0)} s",
        f"- **Tarifs & enrichissement 2013 `ToU` :** {timings.get('tariffs_enrichment_seconds', 0)} s",
        f"- **Analyses Spark SQL & graphiques :** {timings.get('spark_sql_analytics_seconds', 0)} s",
        f"- **Durée totale :** {timings.get('total_seconds', 0)} s",
    ])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_phase2_pipeline(
    config: SparkProcessingConfig | None = None,
    max_files: int | None = None,
    skip_parquet: bool = False,
    skip_analytics: bool = False,
    driver_memory: str | None = None,
) -> dict[str, Any]:
    """Execute the full EnergyPulse Phase 2 Apache Spark pipeline."""
    cfg = config or get_spark_config()
    ensure_phase2_directories(cfg)

    disk_before = check_available_disk_space(cfg.processed_dir, cfg.min_required_free_gb)
    logger.info("Disk space before Phase 2: %.2f GiB free", disk_before["free_gb"])
    env_info = inspect_spark_environment()

    t_total_start = time.perf_counter()
    timings: dict[str, float] = {}
    manifest: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "environment": env_info,
        "session_timezone": cfg.session_timezone,
        "disk_before": disk_before,
        "max_files_limit": max_files,
    }

    with managed_spark_session(config=cfg, driver_memory=driver_memory) as spark:
        manifest["spark_version"] = spark.version
        manifest["spark_master"] = spark.sparkContext.master

        if not skip_parquet:
            t0 = time.perf_counter()
            raw_df, csv_files = ingest_raw_consumption(spark, config=cfg, max_files=max_files)
            manifest["csv_files_processed"] = len(csv_files)

            annotated_df, valid_df, invalid_df = standardize_and_validate_consumption(raw_df, config=cfg)
            pre_metrics = compute_pre_dedup_quality_metrics(
                annotated_df,
                high_outlier_threshold=cfg.high_outlier_threshold_kwh,
            )
            manifest["pre_dedup_quality_metrics"] = pre_metrics

            if pre_metrics["invalid_rows"] > 0:
                logger.warning(
                    "Quarantining %d invalid consumption rows -> %s",
                    pre_metrics["invalid_rows"],
                    cfg.quarantine_invalid_dir,
                )
                invalid_df.write.mode("overwrite").parquet(str(cfg.quarantine_invalid_dir))
            timings["ingestion_validation_seconds"] = round(time.perf_counter() - t0, 2)

            t1 = time.perf_counter()
            dedup_info = deduplicate_and_write_parquet(spark, valid_df, config=cfg, use_staging=True)
            manifest["deduplication_and_parquet"] = dedup_info
            timings["dedup_parquet_seconds"] = round(time.perf_counter() - t1, 2)

            t2 = time.perf_counter()
            tariffs_df, tariffs_info = load_and_write_tariffs_parquet(spark, config=cfg)
            manifest["tariffs_parquet"] = tariffs_info

            consumption_parquet_df = spark.read.parquet(str(cfg.parquet_consumption_dir))
            _, enrichment_info = enrich_2013_tou_with_tariffs(
                consumption_parquet_df,
                tariffs_df,
                config=cfg,
                write_parquet=True,
            )
            manifest["tou_2013_enrichment"] = enrichment_info
            timings["tariffs_enrichment_seconds"] = round(time.perf_counter() - t2, 2)
        else:
            logger.info("Skipping Parquet generation; reusing existing Parquet datasets")
            manifest["deduplication_and_parquet"] = {
                "parquet_dir": str(cfg.parquet_consumption_dir),
                "parquet_stats": measure_directory_stats(cfg.parquet_consumption_dir),
            }
            manifest["tariffs_parquet"] = {
                "parquet_dir": str(cfg.parquet_tariffs_dir),
                "parquet_stats": measure_directory_stats(cfg.parquet_tariffs_dir),
            }
            manifest["tou_2013_enrichment"] = {
                "parquet_dir": str(cfg.parquet_tou_2013_enriched_dir),
                "parquet_stats": measure_directory_stats(cfg.parquet_tou_2013_enriched_dir),
            }

        if not skip_analytics:
            t3 = time.perf_counter()
            sql_results = run_spark_sql_analysis(spark, config=cfg)
            manifest["spark_sql_summary"] = {
                "global_kpis": sql_results["global_kpis"],
                "std_vs_tou_overall": sql_results["std_vs_tou_overall"],
                "std_vs_tou_2013": sql_results["std_vs_tou_2013"],
                "tou_2013_by_tariff_period": sql_results["tou_2013_by_tariff_period"],
                "weekday_vs_weekend": sql_results["weekday_vs_weekend"],
                "generated_figures": sql_results.get("generated_figures", []),
            }
            timings["spark_sql_analytics_seconds"] = round(time.perf_counter() - t3, 2)

    timings["total_seconds"] = round(time.perf_counter() - t_total_start, 2)
    manifest["timings_seconds"] = timings
    manifest["disk_after"] = check_available_disk_space(cfg.processed_dir, 0.5)

    manifest_path = save_json(manifest, cfg.metadata_dir / "phase2_spark_manifest.json")
    _write_phase2_markdown_report(manifest, cfg.phase2_reports_dir / "phase2_spark_report.md")
    logger.info("Phase 2 pipeline finished in %.2fs. Manifest: %s", timings["total_seconds"], manifest_path)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run EnergyPulse Phase 2 distributed Apache Spark pipeline."
    )
    parser.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="Optional limit on number of consumption CSV files (default: all 168).",
    )
    parser.add_argument(
        "--skip-parquet",
        action="store_true",
        help="Skip CSV ingestion/deduplication and run Spark SQL analytics on existing Parquet.",
    )
    parser.add_argument(
        "--skip-analytics",
        action="store_true",
        help="Skip Spark SQL analytics and figure generation.",
    )
    parser.add_argument(
        "--driver-memory",
        type=str,
        default=None,
        help="Override Spark driver memory (default: 3g).",
    )
    args = parser.parse_args()
    run_phase2_pipeline(
        max_files=args.max_files,
        skip_parquet=args.skip_parquet,
        skip_analytics=args.skip_analytics,
        driver_memory=args.driver_memory,
    )


if __name__ == "__main__":
    main()
