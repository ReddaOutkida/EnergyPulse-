"""Unit and integration tests for EnergyPulse Phase 1 data ingestion modules."""

from __future__ import annotations

from pathlib import Path
import shutil
import zipfile

import pandas as pd
import pytest

from src.data_ingestion.config import IngestionConfig, get_config
from src.data_ingestion.data_quality import _detect_unusual_missing_rate_files
from src.data_ingestion.extract import run_extraction
from src.data_ingestion.inspect_consumption import (
    EXPECTED_RAW_COLUMNS,
    inspect_single_file,
    verify_all_csv_headers,
)
from src.data_ingestion.inspect_tariffs import inspect_tariffs_workbook
from src.data_ingestion.prepare_data import (
    build_consumption_schema_contract,
    build_tariffs_schema_contract,
    standardize_consumption_chunk,
)
from src.data_ingestion.utils import list_consumption_csvs, sha256_file


def test_real_raw_dataset_organization() -> None:
    """Verify original files are preserved and 168 raw CSVs + Tariffs.xlsx are staged."""
    cfg = get_config()
    assert cfg.consumption_zip_path.exists(), "Original ZIP archive must remain in dataset/"
    assert cfg.tariffs_source_path.exists(), "Original Tariffs.xlsx must remain in dataset/"

    csvs = list_consumption_csvs(cfg.raw_consumption_dir)
    assert len(csvs) == 168
    assert cfg.tariffs_raw_path.exists()
    assert sha256_file(cfg.tariffs_source_path) == sha256_file(cfg.tariffs_raw_path)


def test_all_168_csv_headers_consistent() -> None:
    """Verify all 168 extracted CSVs share the exact 4-column header."""
    cfg = get_config()
    csvs = list_consumption_csvs(cfg.raw_consumption_dir)
    hdr_result = verify_all_csv_headers(csvs)
    assert hdr_result["file_count"] == 168
    assert hdr_result["all_headers_identical"] is True
    assert hdr_result["all_headers_match_expected"] is True


def test_inspect_single_file_handles_nulls_zeros_duplicates_and_internal_headers(
    tmp_path: Path,
) -> None:
    """Validate chunked single-file inspection on synthetic edge cases."""
    csv_path = tmp_path / "synthetic_lcl.csv"
    header = ",".join(EXPECTED_RAW_COLUMNS)
    rows = [
        header,
        "MAC000001,Std,2013-01-01 00:00:00.0000000, 0",          # valid zero
        "MAC000001,Std,2013-01-01 00:00:00.0000000, 0",          # exact duplicate
        "MAC000001,Std,2013-01-01 00:30:00.0000000, 0.25",       # valid
        "MAC000001,Std,2013-01-01 00:30:00.0000000, 0.50",       # conflicting key duplicate
        "MAC000001,Std,2013-01-01 01:00:00.0000000,Null",        # Null token
        "MAC000001,Std,2013-01-01 01:30:00.0000000, -0.1",       # negative invalid
        "MAC000001,Std,bad-timestamp, 0.4",                      # invalid datetime
        header,                                                  # internal repeated header
    ]
    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")

    result = inspect_single_file(str(csv_path), chunk_size=3, sample_stride=0)
    assert result["row_count"] == 8
    assert result["internal_header_rows"] == 1
    assert result["distinct_meter_count"] == 1
    assert result["null_token_kwh"] == 1
    assert result["invalid_datetime"] == 1
    assert result["negative_kwh_count"] == 1
    assert result["zero_kwh_count"] == 2
    assert result["exact_duplicate_rows"] == 1
    assert result["key_duplicate_rows"] == 2
    assert result["conflicting_key_duplicates"] == 1


def test_standardize_consumption_chunk_preserves_valid_zeros() -> None:
    """Confirm valid 0.0 readings are marked valid while Null and negatives are flagged."""
    raw_df = pd.DataFrame(
        {
            "LCLid": ["MAC000002", "MAC000002", "MAC000002", "LCLid"],
            "stdorToU": ["Std", "Std", "ToU", "stdorToU"],
            "DateTime": [
                "2013-06-01 00:00:00.0000000",
                "2013-06-01 00:30:00.0000000",
                "2013-06-01 01:00:00.0000000",
                "DateTime",
            ],
            "KWH/hh (per half hour) ": [" 0", "Null", " -0.5", "KWH/hh (per half hour) "],
        }
    )
    std = standardize_consumption_chunk(raw_df)
    assert len(std) == 3  # internal header filtered
    assert bool(std.loc[0, "is_zero_consumption"]) is True
    assert bool(std.loc[0, "is_valid_record"]) is True
    assert pd.isna(std.loc[1, "kwh_hh"])
    assert bool(std.loc[1, "is_valid_record"]) is False
    assert "missing_kwh_null" in str(std.loc[1, "quality_issue"])
    assert bool(std.loc[2, "is_valid_record"]) is False
    assert "negative_kwh" in str(std.loc[2, "quality_issue"])


def test_extraction_idempotency_in_sandbox(tmp_path: Path) -> None:
    """Test ZIP extraction and Tariffs staging in an isolated temp workspace."""
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()
    zip_path = dataset_dir / "test_lcl.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("Nested/LCL-test_0.csv", "LCLid,stdorToU,DateTime,KWH/hh (per half hour) \nMAC1,Std,2013-01-01 00:00:00.0000000, 0.1\n")
        zf.writestr("Nested/LCL-test_1.csv", "LCLid,stdorToU,DateTime,KWH/hh (per half hour) \nMAC2,ToU,2013-01-01 00:00:00.0000000, 0.2\n")

    tariffs_src = dataset_dir / "Tariffs.xlsx"
    shutil.copy2(get_config().tariffs_source_path, tariffs_src)

    cfg = IngestionConfig(
        project_root=tmp_path,
        dataset_dir=dataset_dir,
        consumption_zip_name="test_lcl.zip",
        tariffs_excel_name="Tariffs.xlsx",
        raw_consumption_dir=tmp_path / "data" / "raw" / "consumption",
        raw_tariffs_dir=tmp_path / "data" / "raw" / "tariffs",
        processed_dir=tmp_path / "data" / "processed",
        metadata_dir=tmp_path / "data" / "metadata",
        reports_dir=tmp_path / "reports" / "data_quality",
        expected_csv_count=2,
    )
    summary1 = run_extraction(cfg)
    assert summary1.extracted_csv_count == 2
    assert summary1.tariffs_verified is True
    assert not summary1.missing_csv_files

    # Second run should reuse existing files cleanly without duplication
    summary2 = run_extraction(cfg)
    assert summary2.extracted_csv_count == 2
    assert len(list(cfg.raw_consumption_dir.glob("*.csv"))) == 2


def test_tariffs_inspection_real_workbook() -> None:
    """Verify Tariffs.xlsx structure and 2013 30-min completeness."""
    report = inspect_tariffs_workbook(get_config())
    assert report["sheet_names"] == ["Sheet1", "Sheet2", "Sheet3"]
    s1 = report["sheets"]["Sheet1"]
    assert s1["row_count"] == 17520
    assert s1["column_count"] == 2
    assert s1["datetime_analysis"]["is_complete_2013_half_hourly"] is True
    assert set(s1["tariff_categories"].keys()) == {"Normal", "Low", "High"}


def test_unusual_missing_rate_fence_detection() -> None:
    """Verify IQR and z-score outlier file detection."""
    df = pd.DataFrame(
        {
            "file_name": [f"f_{i}.csv" for i in range(10)],
            "row_count": [1000] * 10,
            "total_kwh_missing_or_unparseable": [1, 1, 1, 1, 1, 1, 1, 1, 1, 250],
            "missing_kwh_pct": [0.1] * 9 + [25.0],
        }
    )
    res = _detect_unusual_missing_rate_files(df)
    assert res["files_above_iqr_fence_count"] == 1
    assert res["files_above_iqr_fence"][0]["file_name"] == "f_9.csv"


def test_schema_contracts_structure() -> None:
    """Verify schema contracts contain expected columns and rules."""
    c_schema = build_consumption_schema_contract()
    t_schema = build_tariffs_schema_contract()
    assert len(c_schema["standardized_columns"]) == 4
    assert len(t_schema["standardized_columns"]) == 2
    assert "Acorn" in c_schema["absent_optional_report_columns"]
