"""Chunk-based inspection of the 168 Low Carbon London electricity consumption CSV files."""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import math
from pathlib import Path
import time
from typing import Any

import numpy as np
import pandas as pd

from .config import IngestionConfig, get_config
from .utils import (
    ensure_directories,
    format_bytes,
    get_logger,
    list_consumption_csvs,
    save_json,
)

logger = get_logger("energypulse.inspect_consumption")

EXPECTED_RAW_COLUMNS: list[str] = [
    "LCLid",
    "stdorToU",
    "DateTime",
    "KWH/hh (per half hour) ",
]

STANDARDIZED_COLUMN_MAP: dict[str, str] = {
    "LCLid": "lcl_id",
    "stdorToU": "tariff_type",
    "DateTime": "measured_at",
    "KWH/hh (per half hour) ": "kwh_hh",
}

DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
LCLID_PATTERN = r"^MAC\d+$"
EXPECTED_TARIFF_TYPES = {"Std", "ToU"}
HIGH_CONSUMPTION_THRESHOLD_KWH = 20.0
SAMPLE_STRIDE = 100


def verify_all_csv_headers(csv_files: list[Path]) -> dict[str, Any]:
    """Read the first line of every CSV file to confirm schema consistency."""
    header_groups: dict[str, list[str]] = {}
    for file_path in csv_files:
        with file_path.open("r", encoding="utf-8", errors="replace") as fh:
            first_line = fh.readline().rstrip("\r\n")
        header_groups.setdefault(first_line, []).append(file_path.name)

    parsed_columns_per_header = {
        hdr: hdr.split(",") for hdr in header_groups
    }
    expected_header = ",".join(EXPECTED_RAW_COLUMNS)
    all_match_expected = (
        len(header_groups) == 1 and expected_header in header_groups
    )
    return {
        "file_count": len(csv_files),
        "distinct_header_count": len(header_groups),
        "header_file_counts": {hdr: len(names) for hdr, names in header_groups.items()},
        "parsed_columns": parsed_columns_per_header,
        "expected_columns": EXPECTED_RAW_COLUMNS,
        "all_headers_identical": len(header_groups) == 1,
        "all_headers_match_expected": all_match_expected,
    }


def sample_consumption_records(
    csv_files: list[Path],
    rows_per_file: int = 5,
) -> dict[str, Any]:
    """Collect first 5 records and representative multi-file samples using Pandas."""
    if not csv_files:
        return {"first_file_head": [], "multi_file_samples": []}

    first_df = pd.read_csv(
        csv_files[0],
        nrows=rows_per_file,
        dtype=str,
        keep_default_na=False,
    )
    sample_indices = sorted(
        {
            0,
            len(csv_files) // 4,
            len(csv_files) // 2,
            (3 * len(csv_files)) // 4,
            len(csv_files) - 1,
        }
    )
    multi_samples: list[dict[str, Any]] = []
    for idx in sample_indices:
        file_path = csv_files[idx]
        df_sample = pd.read_csv(
            file_path,
            nrows=rows_per_file,
            dtype=str,
            keep_default_na=False,
        )
        multi_samples.append(
            {
                "file_name": file_path.name,
                "columns": list(df_sample.columns),
                "rows": df_sample.to_dict(orient="records"),
            }
        )

    return {
        "first_file_name": csv_files[0].name,
        "first_file_dtypes_raw": {col: str(dt) for col, dt in pd.read_csv(csv_files[0], nrows=1000).dtypes.items()},
        "first_file_head": first_df.to_dict(orient="records"),
        "multi_file_samples": multi_samples,
    }


def inspect_single_file(
    file_path_str: str,
    chunk_size: int = 200_000,
    high_kwh_threshold: float = HIGH_CONSUMPTION_THRESHOLD_KWH,
    sample_stride: int = SAMPLE_STRIDE,
) -> dict[str, Any]:
    """Inspect and validate a single consumption CSV file using chunked Pandas reads."""
    file_path = Path(file_path_str)
    file_size = file_path.stat().st_size

    total_rows = 0
    internal_header_rows = 0
    missing_lclid = 0
    invalid_lclid = 0
    missing_tariff = 0
    unexpected_tariff = 0
    missing_datetime = 0
    invalid_datetime = 0
    null_token_kwh = 0
    empty_kwh = 0
    other_non_numeric_kwh = 0
    valid_kwh_count = 0
    zero_kwh_count = 0
    negative_kwh_count = 0
    high_outlier_count = 0

    kwh_sum = 0.0
    kwh_sum_sq = 0.0
    kwh_min: float | None = None
    kwh_max: float | None = None

    min_dt: str | None = None
    max_dt: str | None = None
    meters: set[str] = set()
    tariff_counts: dict[str, int] = {}
    sampled_kwh: list[float] = []
    invalid_samples: list[dict[str, Any]] = []

    key_hash_parts: list[pd.Series] = []
    exact_hash_parts: list[pd.Series] = []
    columns_seen: list[str] = []
    regex_valid_cache: dict[str, bool] = {}

    for chunk in pd.read_csv(
        file_path,
        chunksize=chunk_size,
        dtype=str,
        keep_default_na=False,
    ):
        if not columns_seen:
            columns_seen = list(chunk.columns)

        kwh_col = chunk.columns[3]
        chunk_len = len(chunk)
        total_rows += chunk_len

        # Detect any repeated header lines embedded inside the CSV body
        is_internal_hdr = chunk["LCLid"].str.strip() == "LCLid"
        hdr_cnt = int(is_internal_hdr.sum())
        internal_header_rows += hdr_cnt

        data_chunk = chunk.loc[~is_internal_hdr] if hdr_cnt else chunk
        if data_chunk.empty:
            continue

        lclid_s = data_chunk["LCLid"].str.strip()
        tariff_s = data_chunk["stdorToU"].str.strip()
        dt_s = data_chunk["DateTime"].str.strip()
        kwh_s = data_chunk[kwh_col].str.strip()

        # LCLid validation using unique-value cache to avoid redundant regex work
        unique_ids = lclid_s.unique()
        unseen_ids = [uid for uid in unique_ids if uid not in regex_valid_cache]
        if unseen_ids:
            matched = pd.Series(unseen_ids, dtype="object").str.match(LCLID_PATTERN, na=False)
            for uid, ok in zip(unseen_ids, matched.tolist()):
                regex_valid_cache[str(uid)] = bool(ok)

        is_missing_id = lclid_s == ""
        invalid_id_vals = [uid for uid in unique_ids if uid != "" and not regex_valid_cache.get(str(uid), False)]
        is_invalid_id = lclid_s.isin(invalid_id_vals) if invalid_id_vals else pd.Series(False, index=data_chunk.index)
        is_valid_id = ~is_missing_id & ~is_invalid_id
        missing_lclid += int(is_missing_id.sum())
        invalid_lclid += int(is_invalid_id.sum())
        meters.update(uid for uid in unique_ids if uid != "" and regex_valid_cache.get(str(uid), False))

        # stdorToU validation
        is_missing_tariff = tariff_s == ""
        missing_tariff += int(is_missing_tariff.sum())
        vc_tariff = tariff_s.value_counts()
        for t_val, t_cnt in vc_tariff.items():
            t_str = str(t_val)
            tariff_counts[t_str] = tariff_counts.get(t_str, 0) + int(t_cnt)
            if t_str != "" and t_str not in EXPECTED_TARIFF_TYPES:
                unexpected_tariff += int(t_cnt)

        # DateTime validation
        is_missing_dt = dt_s == ""
        missing_datetime += int(is_missing_dt.sum())
        parsed_dt = pd.to_datetime(dt_s, format=DATETIME_FORMAT, errors="coerce")
        is_bad_dt = ~is_missing_dt & parsed_dt.isna()
        if is_bad_dt.any():
            fallback_dt = pd.to_datetime(dt_s.loc[is_bad_dt], errors="coerce")
            parsed_dt.loc[is_bad_dt] = fallback_dt
            is_bad_dt = ~is_missing_dt & parsed_dt.isna()
        invalid_datetime += int(is_bad_dt.sum())

        valid_dt = parsed_dt.dropna()
        if not valid_dt.empty:
            c_min_dt = valid_dt.min().isoformat()
            c_max_dt = valid_dt.max().isoformat()
            min_dt = c_min_dt if min_dt is None or c_min_dt < min_dt else min_dt
            max_dt = c_max_dt if max_dt is None or c_max_dt > max_dt else max_dt

        # Consumption numeric validation
        is_null_tok = kwh_s.str.lower() == "null"
        is_empty_kwh = kwh_s == ""
        null_token_kwh += int(is_null_tok.sum())
        empty_kwh += int(is_empty_kwh.sum())

        num_kwh = pd.to_numeric(kwh_s, errors="coerce")
        is_other_non_num = (~is_null_tok) & (~is_empty_kwh) & num_kwh.isna()
        other_non_numeric_kwh += int(is_other_non_num.sum())

        valid_num = num_kwh.dropna()
        if not valid_num.empty:
            valid_kwh_count += int(len(valid_num))
            zero_kwh_count += int((valid_num == 0.0).sum())
            negative_kwh_count += int((valid_num < 0.0).sum())
            high_outlier_count += int((valid_num > high_kwh_threshold).sum())

            arr = valid_num.to_numpy(dtype=np.float64)
            kwh_sum += float(arr.sum())
            kwh_sum_sq += float(np.square(arr).sum())
            c_min = float(arr.min())
            c_max = float(arr.max())
            kwh_min = c_min if kwh_min is None or c_min < kwh_min else kwh_min
            kwh_max = c_max if kwh_max is None or c_max > kwh_max else kwh_max
            if sample_stride > 0:
                sampled_kwh.extend(arr[::sample_stride].tolist())

        # Traceability samples (up to 5 per file across issue types)
        if len(invalid_samples) < 5:
            issue_mask = is_missing_id | is_invalid_id | is_bad_dt | is_other_non_num | (num_kwh < 0) | is_null_tok
            if issue_mask.any():
                sample_rows = data_chunk.loc[issue_mask].head(5 - len(invalid_samples))
                for idx, row in sample_rows.iterrows():
                    reasons: list[str] = []
                    if bool(is_missing_id.loc[idx]):
                        reasons.append("missing_lclid")
                    elif bool(is_invalid_id.loc[idx]):
                        reasons.append("invalid_lclid")
                    if bool(is_bad_dt.loc[idx]):
                        reasons.append("invalid_datetime")
                    if bool(is_null_tok.loc[idx]):
                        reasons.append("null_token_kwh")
                    if bool(is_other_non_num.loc[idx]):
                        reasons.append("non_numeric_kwh")
                    if pd.notna(num_kwh.loc[idx]) and float(num_kwh.loc[idx]) < 0:
                        reasons.append("negative_kwh")
                    invalid_samples.append(
                        {
                            "file_name": file_path.name,
                            "LCLid": row["LCLid"],
                            "stdorToU": row["stdorToU"],
                            "DateTime": row["DateTime"],
                            "kwh_raw": row[kwh_col],
                            "reasons": ",".join(reasons),
                        }
                    )

        # Compact 64-bit hash vectors for per-file exact and key duplicate checks
        normalized_df = pd.DataFrame(
            {
                "lcl_id": lclid_s,
                "tariff_type": tariff_s,
                "measured_at": dt_s,
                "kwh_raw": kwh_s,
            }
        )
        exact_hash_parts.append(pd.util.hash_pandas_object(normalized_df, index=False))
        key_hash_parts.append(
            pd.util.hash_pandas_object(normalized_df[["lcl_id", "measured_at"]], index=False)
        )

    # Per-file exact and key duplicate checks
    exact_duplicate_rows = 0
    key_duplicate_rows = 0
    if exact_hash_parts:
        exact_duplicate_rows = int(pd.concat(exact_hash_parts, ignore_index=True).duplicated().sum())
        key_duplicate_rows = int(pd.concat(key_hash_parts, ignore_index=True).duplicated().sum())

    total_kwh_missing = null_token_kwh + empty_kwh + other_non_numeric_kwh
    missing_kwh_pct = (total_kwh_missing / total_rows * 100.0) if total_rows else 0.0

    return {
        "file_name": file_path.name,
        "file_size_bytes": int(file_size),
        "columns": columns_seen,
        "column_count": len(columns_seen),
        "row_count": int(total_rows),
        "internal_header_rows": int(internal_header_rows),
        "distinct_meters": sorted(meters),
        "distinct_meter_count": len(meters),
        "tariff_counts": tariff_counts,
        "min_datetime": min_dt,
        "max_datetime": max_dt,
        "missing_lclid": int(missing_lclid),
        "invalid_lclid": int(invalid_lclid),
        "missing_tariff": int(missing_tariff),
        "unexpected_tariff": int(unexpected_tariff),
        "missing_datetime": int(missing_datetime),
        "invalid_datetime": int(invalid_datetime),
        "null_token_kwh": int(null_token_kwh),
        "empty_kwh": int(empty_kwh),
        "other_non_numeric_kwh": int(other_non_numeric_kwh),
        "total_kwh_missing_or_unparseable": int(total_kwh_missing),
        "missing_kwh_pct": round(missing_kwh_pct, 6),
        "valid_kwh_count": int(valid_kwh_count),
        "zero_kwh_count": int(zero_kwh_count),
        "negative_kwh_count": int(negative_kwh_count),
        "high_outlier_count": int(high_outlier_count),
        "kwh_sum": kwh_sum,
        "kwh_sum_sq": kwh_sum_sq,
        "kwh_min": kwh_min,
        "kwh_max": kwh_max,
        "exact_duplicate_rows": int(exact_duplicate_rows),
        "key_duplicate_rows": int(key_duplicate_rows),
        "conflicting_key_duplicates": int(max(0, key_duplicate_rows - exact_duplicate_rows)),
        "sampled_kwh": sampled_kwh,
        "invalid_samples": invalid_samples,
    }


def aggregate_file_metrics(
    file_results: list[dict[str, Any]],
    header_check: dict[str, Any],
    sample_records: dict[str, Any],
    total_csv_files_on_disk: int,
    elapsed_seconds: float,
) -> dict[str, Any]:
    """Aggregate per-file metrics into global dataset statistics without full-data RAM load."""
    total_rows = sum(r["row_count"] for r in file_results)
    total_bytes = sum(r["file_size_bytes"] for r in file_results)
    total_internal_headers = sum(r["internal_header_rows"] for r in file_results)

    all_meters: set[str] = set()
    meter_file_occurrences: dict[str, int] = {}
    tariff_totals: dict[str, int] = {}

    min_dts: list[str] = []
    max_dts: list[str] = []
    kwh_mins: list[float] = []
    kwh_maxs: list[float] = []
    sampled_values: list[float] = []

    valid_kwh_total = 0
    zero_kwh_total = 0
    negative_kwh_total = 0
    high_outlier_total = 0
    kwh_sum_total = 0.0
    kwh_sum_sq_total = 0.0

    for r in file_results:
        for meter in r["distinct_meters"]:
            all_meters.add(meter)
            meter_file_occurrences[meter] = meter_file_occurrences.get(meter, 0) + 1
        for t_key, t_val in r["tariff_counts"].items():
            tariff_totals[t_key] = tariff_totals.get(t_key, 0) + t_val
        if r["min_datetime"]:
            min_dts.append(r["min_datetime"])
        if r["max_datetime"]:
            max_dts.append(r["max_datetime"])
        if r["kwh_min"] is not None:
            kwh_mins.append(r["kwh_min"])
        if r["kwh_max"] is not None:
            kwh_maxs.append(r["kwh_max"])

        valid_kwh_total += r["valid_kwh_count"]
        zero_kwh_total += r["zero_kwh_count"]
        negative_kwh_total += r["negative_kwh_count"]
        high_outlier_total += r["high_outlier_count"]
        kwh_sum_total += r["kwh_sum"]
        kwh_sum_sq_total += r["kwh_sum_sq"]
        sampled_values.extend(r["sampled_kwh"])

    cross_file_meters = [m for m, cnt in meter_file_occurrences.items() if cnt > 1]
    mean_kwh = (kwh_sum_total / valid_kwh_total) if valid_kwh_total else None
    std_kwh = None
    if valid_kwh_total > 1 and mean_kwh is not None:
        variance = max(0.0, (kwh_sum_sq_total / valid_kwh_total) - (mean_kwh ** 2))
        std_kwh = math.sqrt(variance)

    quantiles: dict[str, float | None] = {
        "q25": None,
        "q50_median": None,
        "q75": None,
        "q95": None,
        "q99": None,
    }
    if sampled_values:
        arr = np.asarray(sampled_values, dtype=np.float64)
        q25, q50, q75, q95, q99 = np.percentile(arr, [25, 50, 75, 95, 99])
        quantiles = {
            "q25": round(float(q25), 6),
            "q50_median": round(float(q50), 6),
            "q75": round(float(q75), 6),
            "q95": round(float(q95), 6),
            "q99": round(float(q99), 6),
        }

    row_counts = [r["row_count"] for r in file_results]
    return {
        "inspected_file_count": len(file_results),
        "total_csv_files_on_disk": total_csv_files_on_disk,
        "is_full_dataset_scan": len(file_results) == total_csv_files_on_disk,
        "elapsed_seconds": round(elapsed_seconds, 2),
        "total_size_bytes": int(total_bytes),
        "total_size_human": format_bytes(total_bytes),
        "header_verification": header_check,
        "sample_records": sample_records,
        "total_data_rows": int(total_rows),
        "internal_repeated_header_rows": int(total_internal_headers),
        "rows_per_file_stats": {
            "min": int(min(row_counts)) if row_counts else 0,
            "max": int(max(row_counts)) if row_counts else 0,
            "mean": round(float(sum(row_counts) / len(row_counts)), 2) if row_counts else 0.0,
        },
        "date_range": {
            "min_datetime": min(min_dts) if min_dts else None,
            "max_datetime": max(max_dts) if max_dts else None,
        },
        "distinct_meter_count": len(all_meters),
        "cross_file_shared_meter_count": len(cross_file_meters),
        "cross_file_shared_meters_sample": sorted(cross_file_meters)[:20],
        "tariff_type_distribution": {
            k: {
                "rows": int(v),
                "percentage": round(float(v / total_rows * 100.0), 4) if total_rows else 0.0,
            }
            for k, v in sorted(tariff_totals.items())
        },
        "numeric_statistics_kwh": {
            "valid_count": int(valid_kwh_total),
            "total_kwh_sum": round(kwh_sum_total, 4),
            "mean": round(mean_kwh, 6) if mean_kwh is not None else None,
            "std": round(std_kwh, 6) if std_kwh is not None else None,
            "min": min(kwh_mins) if kwh_mins else None,
            "max": max(kwh_maxs) if kwh_maxs else None,
            "sampled_quantiles_stride_100": quantiles,
            "sampled_quantile_points": len(sampled_values),
            "zero_consumption_count": int(zero_kwh_total),
            "zero_consumption_pct": round(float(zero_kwh_total / valid_kwh_total * 100.0), 4)
            if valid_kwh_total
            else 0.0,
            "negative_count": int(negative_kwh_total),
            "high_outlier_gt_20_kwh_count": int(high_outlier_total),
        },
    }


def run_consumption_inspection(
    config: IngestionConfig | None = None,
    max_files: int | None = None,
    workers: int = 3,
    chunk_size: int | None = None,
) -> dict[str, Any]:
    """Run full or sampled chunked inspection of the consumption CSV files."""
    cfg = config or get_config()
    ensure_directories(cfg)

    all_csvs = list_consumption_csvs(cfg.raw_consumption_dir)
    if not all_csvs:
        raise FileNotFoundError(f"No CSV files found in {cfg.raw_consumption_dir}")

    target_csvs = all_csvs[:max_files] if max_files is not None else all_csvs
    effective_chunk = chunk_size or cfg.chunk_size

    logger.info(
        "Verifying headers across all %d CSV files...",
        len(all_csvs),
    )
    header_check = verify_all_csv_headers(all_csvs)
    sample_records = sample_consumption_records(all_csvs)

    logger.info(
        "Starting chunked inspection of %d CSV files (chunk_size=%d, workers=%d)...",
        len(target_csvs),
        effective_chunk,
        workers,
    )
    t0 = time.perf_counter()
    results_by_name: dict[str, dict[str, Any]] = {}

    if workers <= 1 or len(target_csvs) <= 1:
        for idx, file_path in enumerate(target_csvs, start=1):
            res = inspect_single_file(str(file_path), chunk_size=effective_chunk)
            results_by_name[res["file_name"]] = res
            if idx % 20 == 0 or idx == len(target_csvs):
                logger.info("Inspected %d/%d files", idx, len(target_csvs))
    else:
        with ProcessPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(
                    inspect_single_file,
                    str(file_path),
                    effective_chunk,
                ): file_path.name
                for file_path in target_csvs
            }
            completed = 0
            for future in as_completed(futures):
                res = future.result()
                results_by_name[res["file_name"]] = res
                completed += 1
                if completed % 24 == 0 or completed == len(target_csvs):
                    logger.info("Inspected %d/%d files", completed, len(target_csvs))

    ordered_results = [results_by_name[p.name] for p in target_csvs]
    elapsed = time.perf_counter() - t0

    summary = aggregate_file_metrics(
        ordered_results,
        header_check=header_check,
        sample_records=sample_records,
        total_csv_files_on_disk=len(all_csvs),
        elapsed_seconds=elapsed,
    )

    # Save per-file metrics (without large sampled_kwh list) for reuse by data_quality.py
    compact_per_file = []
    for r in ordered_results:
        copy_r = dict(r)
        copy_r.pop("sampled_kwh", None)
        compact_per_file.append(copy_r)

    save_json(compact_per_file, cfg.metadata_dir / "per_file_metrics.json")

    # Save CSV inventory table
    inventory_rows = [
        {
            "file_name": r["file_name"],
            "file_size_bytes": r["file_size_bytes"],
            "column_count": r["column_count"],
            "row_count": r["row_count"],
            "internal_header_rows": r["internal_header_rows"],
            "distinct_meter_count": r["distinct_meter_count"],
            "min_datetime": r["min_datetime"],
            "max_datetime": r["max_datetime"],
            "valid_kwh_count": r["valid_kwh_count"],
            "null_token_kwh": r["null_token_kwh"],
            "zero_kwh_count": r["zero_kwh_count"],
            "exact_duplicate_rows": r["exact_duplicate_rows"],
            "key_duplicate_rows": r["key_duplicate_rows"],
        }
        for r in ordered_results
    ]
    pd.DataFrame(inventory_rows).to_csv(
        cfg.metadata_dir / "consumption_files_inventory.csv",
        index=False,
    )

    save_json(summary, cfg.reports_dir / "consumption_inspection.json")
    _write_consumption_markdown(summary, cfg.reports_dir / "consumption_inspection.md")

    logger.info(
        "Consumption inspection complete in %.2fs: %d files, %d total rows, %d distinct meters.",
        elapsed,
        summary["inspected_file_count"],
        summary["total_data_rows"],
        summary["distinct_meter_count"],
    )
    return summary


def _write_consumption_markdown(summary: dict[str, Any], output_path: Path) -> None:
    """Write a French Markdown summary of the consumption inspection results."""
    hdr = summary["header_verification"]
    num = summary["numeric_statistics_kwh"]
    q = num["sampled_quantiles_stride_100"]

    lines = [
        "# Inspection du jeu de données de consommation (*Low Carbon London*)",
        "",
        f"- **Fichiers CSV sur disque :** {summary['total_csv_files_on_disk']}",
        f"- **Fichiers inspectés :** {summary['inspected_file_count']} (scan complet : {'Oui' if summary['is_full_dataset_scan'] else 'Non'})",
        f"- **Taille totale inspectée :** {summary['total_size_human']} ({summary['total_size_bytes']} octets)",
        f"- **Nombre total de lignes de données :** {summary['total_data_rows']:,}".replace(",", " "),
        f"- **En-têtes répétés entre fichiers :** {summary['total_csv_files_on_disk']} (1 ligne d'en-tête par fichier)",
        f"- **En-têtes répétés à l'intérieur des fichiers :** {summary['internal_repeated_header_rows']}",
        f"- **Nombre de compteurs distincts (`LCLid`) :** {summary['distinct_meter_count']:,}".replace(",", " "),
        f"- **Compteurs partagés entre plusieurs fichiers :** {summary['cross_file_shared_meter_count']}",
        f"- **Plage temporelle :** `{summary['date_range']['min_datetime']}` → `{summary['date_range']['max_datetime']}`",
        "",
        "## Vérification du schéma des CSV",
        "",
        f"- **En-têtes identiques sur les {hdr['file_count']} fichiers :** {'Oui' if hdr['all_headers_identical'] else 'Non'}",
        f"- **Colonnes réelles détectées ({len(EXPECTED_RAW_COLUMNS)}) :** {', '.join(f'`{c}`' for c in EXPECTED_RAW_COLUMNS)}",
        "- **Remarque importante :** Contrairement à la structure prévisionnelle du rapport (qui évoquait 6 colonnes avec `Acorn` et `Acorn_grouped`), les 168 fichiers CSV fournis contiennent exactement 4 colonnes. De plus, la colonne `KWH/hh (per half hour) ` comporte un espace final dans l'en-tête brut.",
        "",
        "## Répartition par type de tarif (`stdorToU`)",
        "",
        "| Catégorie | Nombre de lignes | Pourcentage |",
        "|---|---|---|",
    ]
    for cat, info in summary["tariff_type_distribution"].items():
        lines.append(f"| `{cat}` | {info['rows']:,} | {info['percentage']}% |".replace(",", " "))

    lines.extend([
        "",
        "## Statistiques descriptives (`KWH/hh (per half hour) `)",
        "",
        f"- **Mesures numériques valides :** {num['valid_count']:,}".replace(",", " "),
        f"- **Consommation totale cumulée :** {num['total_kwh_sum']:,.2f} kWh".replace(",", " "),
        f"- **Moyenne :** {num['mean']} kWh/demi-heure",
        f"- **Écart-type :** {num['std']} kWh/demi-heure",
        f"- **Minimum :** {num['min']} kWh",
        f"- **Maximum :** {num['max']} kWh",
        f"- **Quantiles (échantillon régulier au pas 100, {num['sampled_quantile_points']:,} points) :** Q25={q['q25']}, Médiane={q['q50_median']}, Q75={q['q75']}, P95={q['q95']}, P99={q['q99']}".replace(",", " "),
        f"- **Mesures à zéro valide (`0.0 kWh`) :** {num['zero_consumption_count']:,} ({num['zero_consumption_pct']}%)".replace(",", " "),
    ])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inspect Low Carbon London consumption CSVs using chunked processing."
    )
    parser.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="Optional limit on number of CSV files to inspect (default: all 168 files).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="Number of worker processes for per-file inspection (default: 3).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=200_000,
        help="Pandas read_csv chunk size (default: 200000).",
    )
    args = parser.parse_args()
    run_consumption_inspection(
        max_files=args.max_files,
        workers=args.workers,
        chunk_size=args.chunk_size,
    )


if __name__ == "__main__":
    main()
