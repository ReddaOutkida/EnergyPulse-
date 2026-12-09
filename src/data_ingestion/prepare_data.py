"""Initial data preparation and schema contracts for future distributed Spark processing."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .config import IngestionConfig, get_config
from .inspect_consumption import (
    DATETIME_FORMAT,
    EXPECTED_RAW_COLUMNS,
    HIGH_CONSUMPTION_THRESHOLD_KWH,
    LCLID_PATTERN,
    STANDARDIZED_COLUMN_MAP,
)
from .utils import (
    ensure_directories,
    get_logger,
    list_consumption_csvs,
    load_json,
    save_json,
)

logger = get_logger("energypulse.prepare_data")


def build_consumption_schema_contract() -> dict[str, Any]:
    """Return canonical schema definition for the Low Carbon London consumption files."""
    return {
        "dataset_name": "low_carbon_london_consumption",
        "source_format": "csv_partitioned_168_files",
        "encoding": "utf-8",
        "has_header_per_file": True,
        "raw_columns": EXPECTED_RAW_COLUMNS,
        "standardized_columns": [
            {
                "raw_name": "LCLid",
                "name": "lcl_id",
                "spark_type": "string",
                "nullable": False,
                "preprocessing": "trim whitespace; validate ^MAC\\d+$",
            },
            {
                "raw_name": "stdorToU",
                "name": "tariff_type",
                "spark_type": "string",
                "nullable": False,
                "allowed_values": ["Std", "ToU"],
                "preprocessing": "trim whitespace",
            },
            {
                "raw_name": "DateTime",
                "name": "measured_at",
                "spark_type": "timestamp",
                "nullable": False,
                "source_format": "yyyy-MM-dd HH:mm:ss.SSSSSSS",
                "preprocessing": "trim whitespace; parse timestamp; reject unparseable into quarantine",
            },
            {
                "raw_name": "KWH/hh (per half hour) ",
                "name": "kwh_hh",
                "spark_type": "double",
                "nullable": True,
                "null_tokens": ["Null", "NULL", "null", ""],
                "preprocessing": "rename trailing-space column; trim leading/trailing spaces; cast to double",
            },
        ],
        "absent_optional_report_columns": [
            "Acorn",
            "Acorn_grouped",
        ],
        "quality_and_deduplication_rules": {
            "preserve_raw_files": True,
            "zero_consumption_policy": "retain_as_valid_measurement",
            "missing_kwh_policy": "flag_and_exclude_from_numeric_aggregations",
            "negative_kwh_policy": "quarantine_as_invalid",
            "high_outlier_threshold_kwh": HIGH_CONSUMPTION_THRESHOLD_KWH,
            "high_outlier_policy": "flag_for_downstream_anomaly_review_do_not_drop_silently",
            "deduplication_key": ["lcl_id", "measured_at"],
            "deduplication_rule": "drop_exact_duplicates_then_resolve_key_conflicts",
            "recommended_partitioning": ["year(measured_at)", "month(measured_at)"],
        },
    }


def build_tariffs_schema_contract() -> dict[str, Any]:
    """Return canonical schema definition for Tariffs.xlsx (Sheet1)."""
    return {
        "dataset_name": "london_tou_tariffs_2013",
        "source_format": "xlsx",
        "primary_sheet": "Sheet1",
        "empty_sheets_ignored": ["Sheet2", "Sheet3"],
        "standardized_columns": [
            {
                "raw_name": "TariffDateTime",
                "name": "tariff_datetime",
                "spark_type": "timestamp",
                "nullable": False,
                "granularity": "30_minutes",
            },
            {
                "raw_name": "Tariff",
                "name": "tariff_period",
                "spark_type": "string",
                "nullable": False,
                "allowed_values": ["Normal", "Low", "High"],
            },
        ],
        "temporal_coverage": {
            "start": "2013-01-01T00:00:00",
            "end": "2013-12-31T23:30:00",
            "expected_intervals": 17520,
        },
    }


def standardize_consumption_chunk(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Apply standardized naming, safe type conversion, and quality flags to a raw chunk."""
    renamed = df_raw.rename(columns=STANDARDIZED_COLUMN_MAP).copy()
    renamed["lcl_id"] = renamed["lcl_id"].astype(str).str.strip()
    renamed["tariff_type"] = renamed["tariff_type"].astype(str).str.strip()
    renamed["measured_at_raw"] = renamed["measured_at"].astype(str).str.strip()
    renamed["kwh_raw"] = renamed["kwh_hh"].astype(str).str.strip()

    # Filter out any embedded header rows if present
    renamed = renamed.loc[renamed["lcl_id"] != "LCLid"].copy()

    renamed["measured_at"] = pd.to_datetime(
        renamed["measured_at_raw"],
        format=DATETIME_FORMAT,
        errors="coerce",
    )
    fallback_mask = renamed["measured_at"].isna() & (renamed["measured_at_raw"] != "")
    if fallback_mask.any():
        renamed.loc[fallback_mask, "measured_at"] = pd.to_datetime(
            renamed.loc[fallback_mask, "measured_at_raw"],
            errors="coerce",
        )

    renamed["kwh_hh"] = pd.to_numeric(renamed["kwh_raw"], errors="coerce")

    valid_id = renamed["lcl_id"].str.match(LCLID_PATTERN, na=False)
    valid_tariff = renamed["tariff_type"].isin(["Std", "ToU"])
    valid_dt = renamed["measured_at"].notna()
    is_null_token = renamed["kwh_raw"].str.lower().isin(["null", ""])
    valid_kwh = renamed["kwh_hh"].notna() & (renamed["kwh_hh"] >= 0.0)

    issues = pd.Series("", index=renamed.index, dtype="object")
    issues = issues.where(valid_id, issues + "invalid_lcl_id;")
    issues = issues.where(valid_tariff, issues + "invalid_tariff_type;")
    issues = issues.where(valid_dt, issues + "invalid_datetime;")
    issues = issues.where(~is_null_token, issues + "missing_kwh_null;")
    issues = issues.where(is_null_token | renamed["kwh_hh"].notna(), issues + "non_numeric_kwh;")
    issues = issues.where(~(renamed["kwh_hh"] < 0), issues + "negative_kwh;")
    issues = issues.where(
        ~(renamed["kwh_hh"] > HIGH_CONSUMPTION_THRESHOLD_KWH),
        issues + "high_consumption_outlier;",
    )
    issues = issues.str.rstrip(";")

    renamed["is_zero_consumption"] = renamed["kwh_hh"] == 0.0
    renamed["is_valid_record"] = valid_id & valid_tariff & valid_dt & valid_kwh
    renamed["quality_issue"] = issues

    ordered_cols = [
        "lcl_id",
        "tariff_type",
        "measured_at",
        "kwh_hh",
        "is_zero_consumption",
        "is_valid_record",
        "quality_issue",
        "measured_at_raw",
        "kwh_raw",
    ]
    return renamed[ordered_cols]


def prepare_tariffs_clean(config: IngestionConfig | None = None) -> Path:
    """Export standardized 2013 tariffs table to data/processed/tariffs_2013_clean.csv."""
    cfg = config or get_config()
    ensure_directories(cfg)

    src = cfg.tariffs_raw_path if cfg.tariffs_raw_path.exists() else cfg.tariffs_source_path
    df = pd.read_excel(src, sheet_name="Sheet1", engine="openpyxl")
    df_clean = pd.DataFrame(
        {
            "tariff_datetime": pd.to_datetime(df["TariffDateTime"], errors="raise"),
            "tariff_period": df["Tariff"].astype(str).str.strip(),
        }
    ).sort_values("tariff_datetime")

    out_path = cfg.processed_dir / "tariffs_2013_clean.csv"
    df_clean.to_csv(out_path, index=False, date_format="%Y-%m-%d %H:%M:%S")
    logger.info("Saved standardized tariffs to %s (%d rows)", out_path, len(df_clean))
    return out_path


def prepare_validation_sample(
    config: IngestionConfig | None = None,
    rows_per_file: int = 10_000,
) -> Path:
    """Standardize a small representative sample (first and last CSV) without loading full data."""
    cfg = config or get_config()
    ensure_directories(cfg)

    csv_files = list_consumption_csvs(cfg.raw_consumption_dir)
    if not csv_files:
        raise FileNotFoundError(f"No CSV files in {cfg.raw_consumption_dir}")

    selected = [csv_files[0]]
    if len(csv_files) > 1:
        selected.append(csv_files[-1])

    frames: list[pd.DataFrame] = []
    for path in selected:
        raw_df = pd.read_csv(
            path,
            nrows=rows_per_file,
            dtype=str,
            keep_default_na=False,
        )
        std_df = standardize_consumption_chunk(raw_df)
        std_df.insert(0, "source_file", path.name)
        frames.append(std_df)

    sample_out = pd.concat(frames, ignore_index=True)
    out_path = cfg.processed_dir / "consumption_sample_standardized.csv"
    sample_out.to_csv(out_path, index=False, date_format="%Y-%m-%d %H:%M:%S")
    logger.info(
        "Saved standardized validation sample to %s (%d rows from %d files)",
        out_path,
        len(sample_out),
        len(selected),
    )
    return out_path


def run_initial_preparation(
    config: IngestionConfig | None = None,
    sample_rows_per_file: int = 10_000,
) -> dict[str, Any]:
    """Create schema contracts, distributed prep manifest, and clean validation outputs."""
    cfg = config or get_config()
    ensure_directories(cfg)

    consumption_schema = build_consumption_schema_contract()
    tariffs_schema = build_tariffs_schema_contract()

    c_schema_path = save_json(consumption_schema, cfg.metadata_dir / "consumption_schema.json")
    t_schema_path = save_json(tariffs_schema, cfg.metadata_dir / "tariffs_schema.json")

    tariffs_clean_path = prepare_tariffs_clean(cfg)
    sample_path = prepare_validation_sample(cfg, rows_per_file=sample_rows_per_file)

    inventory_path = cfg.metadata_dir / "per_file_metrics.json"
    partitions_summary: list[dict[str, Any]] = []
    if inventory_path.exists():
        per_file = load_json(inventory_path)
        for item in per_file:
            partitions_summary.append(
                {
                    "file_name": item["file_name"],
                    "row_count": item["row_count"],
                    "file_size_bytes": item["file_size_bytes"],
                    "schema_valid": item["columns"] == EXPECTED_RAW_COLUMNS,
                    "needs_deduplication": item["key_duplicate_rows"] > 0,
                    "has_missing_kwh": item["total_kwh_missing_or_unparseable"] > 0,
                    "ready_for_distributed_ingestion": (
                        item["columns"] == EXPECTED_RAW_COLUMNS
                        and item["invalid_datetime"] == 0
                        and item["negative_kwh_count"] == 0
                    ),
                }
            )

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "consumption_schema_file": str(c_schema_path.relative_to(cfg.project_root)),
        "tariffs_schema_file": str(t_schema_path.relative_to(cfg.project_root)),
        "tariffs_clean_file": str(tariffs_clean_path.relative_to(cfg.project_root)),
        "sample_standardized_file": str(sample_path.relative_to(cfg.project_root)),
        "partition_count": len(partitions_summary),
        "partitions_ready_count": sum(
            1 for p in partitions_summary if p["ready_for_distributed_ingestion"]
        ),
        "partitions": partitions_summary,
    }
    manifest_path = save_json(
        manifest,
        cfg.metadata_dir / "distributed_prep_manifest.json",
    )
    logger.info("Initial data preparation complete. Manifest: %s", manifest_path)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run EnergyPulse initial data preparation and schema export."
    )
    parser.add_argument(
        "--sample-rows-per-file",
        type=int,
        default=10_000,
        help="Rows per sample file to write to data/processed/consumption_sample_standardized.csv",
    )
    args = parser.parse_args()
    run_initial_preparation(sample_rows_per_file=args.sample_rows_per_file)


if __name__ == "__main__":
    main()
