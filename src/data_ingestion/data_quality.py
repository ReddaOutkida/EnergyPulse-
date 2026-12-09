"""Data type validation and data quality assessment for EnergyPulse Phase 1."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .config import IngestionConfig, get_config
from .inspect_consumption import (
    HIGH_CONSUMPTION_THRESHOLD_KWH,
    run_consumption_inspection,
)
from .utils import ensure_directories, get_logger, load_json, save_json

logger = get_logger("energypulse.data_quality")


def _detect_unusual_missing_rate_files(df_files: pd.DataFrame) -> dict[str, Any]:
    """Identify files whose missing/unparseable kWh rate exceeds statistical fences."""
    rates = df_files["missing_kwh_pct"].astype(float)
    mean_rate = float(rates.mean()) if len(rates) else 0.0
    std_rate = float(rates.std(ddof=0)) if len(rates) else 0.0
    q1 = float(rates.quantile(0.25)) if len(rates) else 0.0
    q3 = float(rates.quantile(0.75)) if len(rates) else 0.0
    iqr = q3 - q1
    iqr_upper = q3 + 1.5 * iqr
    z_upper = mean_rate + 2.0 * std_rate

    unusual_iqr = df_files.loc[rates > iqr_upper, ["file_name", "row_count", "total_kwh_missing_or_unparseable", "missing_kwh_pct"]]
    unusual_z = df_files.loc[rates > z_upper, ["file_name", "row_count", "total_kwh_missing_or_unparseable", "missing_kwh_pct"]]
    top_10 = df_files.sort_values("missing_kwh_pct", ascending=False).head(10)[
        ["file_name", "row_count", "total_kwh_missing_or_unparseable", "missing_kwh_pct"]
    ]

    return {
        "mean_missing_kwh_pct": round(mean_rate, 6),
        "std_missing_kwh_pct": round(std_rate, 6),
        "q1_pct": round(q1, 6),
        "q3_pct": round(q3, 6),
        "iqr_upper_fence_pct": round(iqr_upper, 6),
        "z2_upper_fence_pct": round(z_upper, 6),
        "files_above_iqr_fence_count": int(len(unusual_iqr)),
        "files_above_iqr_fence": unusual_iqr.to_dict(orient="records"),
        "files_above_z2_fence_count": int(len(unusual_z)),
        "files_above_z2_fence": unusual_z.to_dict(orient="records"),
        "top_10_highest_missing_files": top_10.to_dict(orient="records"),
    }


def run_data_quality_assessment(
    config: IngestionConfig | None = None,
    rescan: bool = False,
    max_files: int | None = None,
    workers: int = 3,
) -> dict[str, Any]:
    """Assess missing values, type conversions, invalid records, and duplicates."""
    cfg = config or get_config()
    ensure_directories(cfg)

    metrics_cache = cfg.metadata_dir / "per_file_metrics.json"
    inspection_cache = cfg.reports_dir / "consumption_inspection.json"

    if rescan or not metrics_cache.exists() or not inspection_cache.exists():
        logger.info("Running chunked consumption scan for quality assessment...")
        run_consumption_inspection(
            config=cfg,
            max_files=max_files,
            workers=workers,
        )

    per_file: list[dict[str, Any]] = load_json(metrics_cache)
    inspection_summary: dict[str, Any] = load_json(inspection_cache)

    df_files = pd.DataFrame(per_file)
    total_rows = int(df_files["row_count"].sum())

    # Aggregate column-level missing & invalid metrics
    missing_lclid = int(df_files["missing_lclid"].sum())
    invalid_lclid = int(df_files["invalid_lclid"].sum())
    missing_tariff = int(df_files["missing_tariff"].sum())
    unexpected_tariff = int(df_files["unexpected_tariff"].sum())
    missing_datetime = int(df_files["missing_datetime"].sum())
    invalid_datetime = int(df_files["invalid_datetime"].sum())

    null_token_kwh = int(df_files["null_token_kwh"].sum())
    empty_kwh = int(df_files["empty_kwh"].sum())
    other_non_numeric_kwh = int(df_files["other_non_numeric_kwh"].sum())
    total_kwh_missing = int(df_files["total_kwh_missing_or_unparseable"].sum())

    valid_kwh_count = int(df_files["valid_kwh_count"].sum())
    zero_kwh_count = int(df_files["zero_kwh_count"].sum())
    negative_kwh_count = int(df_files["negative_kwh_count"].sum())
    high_outlier_count = int(df_files["high_outlier_count"].sum())

    exact_duplicate_rows = int(df_files["exact_duplicate_rows"].sum())
    key_duplicate_rows = int(df_files["key_duplicate_rows"].sum())
    conflicting_key_duplicates = int(df_files["conflicting_key_duplicates"].sum())

    def pct(count: int) -> float:
        return round(float(count / total_rows * 100.0), 6) if total_rows else 0.0

    # Collect traceability samples
    all_invalid_samples: list[dict[str, Any]] = []
    for item in per_file:
        all_invalid_samples.extend(item.get("invalid_samples", []))
    if all_invalid_samples:
        pd.DataFrame(all_invalid_samples).to_csv(
            cfg.reports_dir / "invalid_records_samples.csv",
            index=False,
        )

    # Save per-file quality table
    quality_cols = [
        "file_name",
        "row_count",
        "internal_header_rows",
        "missing_lclid",
        "invalid_lclid",
        "missing_datetime",
        "invalid_datetime",
        "null_token_kwh",
        "empty_kwh",
        "other_non_numeric_kwh",
        "total_kwh_missing_or_unparseable",
        "missing_kwh_pct",
        "valid_kwh_count",
        "zero_kwh_count",
        "negative_kwh_count",
        "high_outlier_count",
        "exact_duplicate_rows",
        "key_duplicate_rows",
        "conflicting_key_duplicates",
    ]
    df_files[quality_cols].to_csv(
        cfg.reports_dir / "file_quality_metrics.csv",
        index=False,
    )

    unusual_missing_analysis = _detect_unusual_missing_rate_files(df_files)

    report: dict[str, Any] = {
        "files_evaluated": int(len(df_files)),
        "total_records_evaluated": total_rows,
        "type_validation": {
            "LCLid": {
                "raw_type": "string",
                "target_type": "string",
                "pattern_rule": "^MAC\\d+$",
                "missing_count": missing_lclid,
                "invalid_pattern_count": invalid_lclid,
            },
            "stdorToU": {
                "raw_type": "string",
                "target_type": "categorical_string",
                "allowed_values": ["Std", "ToU"],
                "missing_count": missing_tariff,
                "unexpected_value_count": unexpected_tariff,
            },
            "DateTime": {
                "raw_type": "string",
                "target_type": "timestamp",
                "expected_format": "%Y-%m-%d %H:%M:%S.%f",
                "missing_count": missing_datetime,
                "unparseable_count": invalid_datetime,
            },
            "KWH/hh (per half hour) ": {
                "raw_type": "string (leading whitespace + 'Null' tokens)",
                "target_type": "double / float64",
                "null_token_count": null_token_kwh,
                "empty_count": empty_kwh,
                "other_non_numeric_count": other_non_numeric_kwh,
                "valid_numeric_count": valid_kwh_count,
            },
        },
        "missing_values_summary": {
            "LCLid": {"count": missing_lclid, "percentage": pct(missing_lclid)},
            "stdorToU": {"count": missing_tariff, "percentage": pct(missing_tariff)},
            "DateTime": {"count": missing_datetime, "percentage": pct(missing_datetime)},
            "KWH/hh (per half hour) ": {
                "count": total_kwh_missing,
                "percentage": pct(total_kwh_missing),
                "breakdown": {
                    "literal_Null_string": null_token_kwh,
                    "empty_string": empty_kwh,
                    "other_non_numeric": other_non_numeric_kwh,
                },
            },
            "unusual_missing_rate_files": unusual_missing_analysis,
        },
        "invalid_and_suspicious_records": {
            "internal_repeated_header_rows": int(df_files["internal_header_rows"].sum()),
            "invalid_timestamps": invalid_datetime,
            "non_numeric_kwh_excluding_null": other_non_numeric_kwh,
            "negative_kwh_records": negative_kwh_count,
            "suspicious_high_kwh_gt_threshold": {
                "threshold_kwh_per_half_hour": HIGH_CONSUMPTION_THRESHOLD_KWH,
                "count": high_outlier_count,
                "percentage_of_valid": round(float(high_outlier_count / valid_kwh_count * 100.0), 6)
                if valid_kwh_count
                else 0.0,
            },
            "valid_zero_consumption_records": {
                "count": zero_kwh_count,
                "percentage_of_valid": round(float(zero_kwh_count / valid_kwh_count * 100.0), 4)
                if valid_kwh_count
                else 0.0,
                "interpretation": "Valid zero half-hour readings (e.g. standby/unoccupied period or low-draw interval), NOT treated as missing or invalid.",
            },
            "traceability_sample_count": len(all_invalid_samples),
        },
        "duplicates_summary": {
            "within_file_exact_duplicate_rows": exact_duplicate_rows,
            "within_file_exact_duplicate_pct": pct(exact_duplicate_rows),
            "within_file_key_duplicate_rows_lclid_datetime": key_duplicate_rows,
            "within_file_key_duplicate_pct": pct(key_duplicate_rows),
            "within_file_conflicting_key_duplicates": conflicting_key_duplicates,
            "files_with_exact_duplicates": int((df_files["exact_duplicate_rows"] > 0).sum()),
            "files_with_key_duplicates": int((df_files["key_duplicate_rows"] > 0).sum()),
            "cross_file_shared_meters": inspection_summary.get("cross_file_shared_meter_count", 0),
            "documented_deduplication_rule": (
                "Raw files are preserved unmodified. For distributed Spark preparation: "
                "(1) strip whitespace and cast types; "
                "(2) drop exact duplicates on all 4 columns; "
                "(3) for remaining duplicate (lcl_id, measured_at) keys, log conflicts if kwh_hh differs "
                "and retain deterministic latest/valid measurement in downstream curated layer."
            ),
        },
    }

    json_path = cfg.reports_dir / "data_quality_report.json"
    save_json(report, json_path)
    _write_quality_markdown(report, cfg.reports_dir / "data_quality_report.md")
    logger.info(
        "Data quality report written to %s (total=%d, kwh_nulls=%d, exact_dups=%d, key_dups=%d, conflicts=%d)",
        json_path,
        total_rows,
        total_kwh_missing,
        exact_duplicate_rows,
        key_duplicate_rows,
        conflicting_key_duplicates,
    )
    return report


def _write_quality_markdown(report: dict[str, Any], output_path: Path) -> None:
    """Write a French Markdown data-quality assessment report."""
    mv = report["missing_values_summary"]
    inv = report["invalid_and_suspicious_records"]
    dup = report["duplicates_summary"]
    unusual = mv["unusual_missing_rate_files"]

    lines = [
        "# Rapport d'évaluation de la qualité des données – EnergyPulse (Phase 1)",
        "",
        f"- **Fichiers évalués :** {report['files_evaluated']}",
        f"- **Enregistrements évalués :** {report['total_records_evaluated']:,}".replace(",", " "),
        "",
        "## 1. Contrôle des types et conversions",
        "",
        "| Colonne brute | Type brut | Type cible | Erreurs de format / conversion |",
        "|---|---|---|---|",
        f"| `LCLid` | texte | `string` (`^MAC\\d+$`) | {report['type_validation']['LCLid']['invalid_pattern_count']:,} |".replace(",", " "),
        f"| `stdorToU` | texte | `string` (`Std` / `ToU`) | {report['type_validation']['stdorToU']['unexpected_value_count']:,} |".replace(",", " "),
        f"| `DateTime` | texte | `timestamp` | {report['type_validation']['DateTime']['unparseable_count']:,} |".replace(",", " "),
        f"| `KWH/hh (per half hour) ` | texte (avec espaces et `'Null'`) | `double` | {report['type_validation']['KWH/hh (per half hour) ']['other_non_numeric_count']:,} (hors `'Null'`) |".replace(",", " "),
        "",
        "## 2. Valeurs manquantes",
        "",
        "| Colonne | Valeurs manquantes | Pourcentage |",
        "|---|---|---|",
        f"| `LCLid` | {mv['LCLid']['count']:,} | {mv['LCLid']['percentage']}% |".replace(",", " "),
        f"| `stdorToU` | {mv['stdorToU']['count']:,} | {mv['stdorToU']['percentage']}% |".replace(",", " "),
        f"| `DateTime` | {mv['DateTime']['count']:,} | {mv['DateTime']['percentage']}% |".replace(",", " "),
        f"| `KWH/hh (per half hour) ` | {mv['KWH/hh (per half hour) ']['count']:,} | {mv['KWH/hh (per half hour) ']['percentage']}% |".replace(",", " "),
        "",
        f"- Détail `KWH/hh` manquant : `'Null'` = {mv['KWH/hh (per half hour) ']['breakdown']['literal_Null_string']:,}, vide = {mv['KWH/hh (per half hour) ']['breakdown']['empty_string']:,}, autre non-numérique = {mv['KWH/hh (per half hour) ']['breakdown']['other_non_numeric']:,}".replace(",", " "),
        f"- Taux moyen de valeurs manquantes par fichier : {unusual['mean_missing_kwh_pct']}% (écart-type : {unusual['std_missing_kwh_pct']}%, seuil IQR : {unusual['iqr_upper_fence_pct']}%)",
        f"- Fichiers dépassant le seuil IQR : {unusual['files_above_iqr_fence_count']} ; dépassant moyenne + 2σ : {unusual['files_above_z2_fence_count']}",
        "",
        "## 3. Enregistrements invalides, suspects et zéros légitimes",
        "",
        f"- **Horodatages invalides :** {inv['invalid_timestamps']:,}".replace(",", " "),
        f"- **Valeurs non numériques hors `'Null'` :** {inv['non_numeric_kwh_excluding_null']:,}".replace(",", " "),
        f"- **Consommations négatives (`< 0`) :** {inv['negative_kwh_records']:,}".replace(",", " "),
        f"- **Valeurs élevées suspectes (`> {inv['suspicious_high_kwh_gt_threshold']['threshold_kwh_per_half_hour']} kWh`) :** {inv['suspicious_high_kwh_gt_threshold']['count']:,} ({inv['suspicious_high_kwh_gt_threshold']['percentage_of_valid']}%)".replace(",", " "),
        f"- **Consommations nulles valides (`0.0 kWh`) :** {inv['valid_zero_consumption_records']['count']:,} ({inv['valid_zero_consumption_records']['percentage_of_valid']}%) — *{inv['valid_zero_consumption_records']['interpretation']}*".replace(",", " "),
        "",
        "## 4. Contrôle des doublons",
        "",
        f"- **Doublons exacts intra-fichier :** {dup['within_file_exact_duplicate_rows']:,} ({dup['within_file_exact_duplicate_pct']}%) sur {dup['files_with_exact_duplicates']} fichiers".replace(",", " "),
        f"- **Doublons sur la clé `(LCLid, DateTime)` :** {dup['within_file_key_duplicate_rows_lclid_datetime']:,} ({dup['within_file_key_duplicate_pct']}%) sur {dup['files_with_key_duplicates']} fichiers".replace(",", " "),
        f"- **Clés dupliquées avec valeurs de consommation conflictuelles :** {dup['within_file_conflicting_key_duplicates']:,}".replace(",", " "),
        f"- **Compteurs présents dans plusieurs fichiers CSV :** {dup['cross_file_shared_meters']}",
        f"- **Règle de déduplication documentée :** {dup['documented_deduplication_rule']}",
    ]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run EnergyPulse type validation and data quality assessment."
    )
    parser.add_argument(
        "--rescan",
        action="store_true",
        help="Force a fresh chunked scan of the consumption CSV files.",
    )
    parser.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="Optional limit on CSV files if rescanning.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="Worker processes if rescanning.",
    )
    args = parser.parse_args()
    run_data_quality_assessment(
        rescan=args.rescan,
        max_files=args.max_files,
        workers=args.workers,
    )


if __name__ == "__main__":
    main()
