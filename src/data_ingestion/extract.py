"""Reliable extraction and verification of raw consumption CSVs and Tariffs.xlsx."""

from __future__ import annotations

import argparse
import shutil
import zipfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from .config import IngestionConfig, get_config
from .utils import ensure_directories, format_bytes, get_logger, save_json, sha256_file

logger = get_logger("energypulse.extract")


@dataclass
class ExtractionSummary:
    """Summary of raw dataset extraction and verification."""

    extracted_at_utc: str
    zip_path: str
    zip_size_bytes: int
    zip_csv_entries: int
    extracted_csv_count: int
    missing_csv_files: list[str]
    unreadable_csv_files: list[str]
    total_extracted_bytes: int
    tariffs_source_path: str
    tariffs_raw_path: str
    tariffs_verified: bool


def extract_consumption_zip(
    config: IngestionConfig | None = None,
    force: bool = False,
) -> tuple[list[Path], list[str]]:
    """Extract CSV files from the source ZIP into data/raw/consumption/.

    Preserves the original filenames (stripping internal archive subdirectories)
    and avoids re-extracting files that already exist with the expected byte size
    unless ``force=True``.
    """
    cfg = config or get_config()
    ensure_directories(cfg)

    zip_path = cfg.consumption_zip_path
    if not zip_path.exists():
        raise FileNotFoundError(f"Consumption archive not found: {zip_path}")

    extracted_paths: list[Path] = []
    expected_names: list[str] = []

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_infos = [
            info
            for info in zf.infolist()
            if not info.is_dir() and info.filename.lower().endswith(".csv")
        ]
        if not csv_infos:
            raise ValueError(f"No CSV entries found inside archive: {zip_path}")

        logger.info(
            "Found %d CSV entries in %s (%s)",
            len(csv_infos),
            zip_path.name,
            format_bytes(zip_path.stat().st_size),
        )

        seen_names: set[str] = set()
        for info in sorted(csv_infos, key=lambda i: Path(i.filename).name):
            filename = Path(info.filename).name
            if filename in seen_names:
                raise ValueError(f"Duplicate CSV filename inside archive: {filename}")
            seen_names.add(filename)
            expected_names.append(filename)

            dest_path = cfg.raw_consumption_dir / filename
            if (
                not force
                and dest_path.exists()
                and dest_path.stat().st_size == info.file_size
            ):
                extracted_paths.append(dest_path)
                continue

            with zf.open(info, "r") as src, dest_path.open("wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
            extracted_paths.append(dest_path)

    logger.info(
        "CSV files ready in %s (%d files)",
        cfg.raw_consumption_dir,
        len(extracted_paths),
    )
    return extracted_paths, expected_names


def stage_tariffs_excel(
    config: IngestionConfig | None = None,
    force: bool = False,
) -> bool:
    """Copy Tariffs.xlsx to data/raw/tariffs/ while keeping the original intact."""
    cfg = config or get_config()
    ensure_directories(cfg)

    src_path = cfg.tariffs_source_path
    dst_path = cfg.tariffs_raw_path
    if not src_path.exists():
        raise FileNotFoundError(f"Tariffs workbook not found: {src_path}")

    if not force and dst_path.exists():
        if sha256_file(src_path) == sha256_file(dst_path):
            logger.info("Tariffs.xlsx already staged and verified at %s", dst_path)
            return True

    shutil.copy2(src_path, dst_path)
    verified = sha256_file(src_path) == sha256_file(dst_path)
    if not verified:
        raise IOError(f"SHA-256 verification failed after copying {src_path} to {dst_path}")
    logger.info("Copied and verified Tariffs.xlsx to %s", dst_path)
    return verified


def verify_extracted_csvs(
    expected_names: list[str],
    config: IngestionConfig | None = None,
) -> tuple[list[str], list[str], int]:
    """Verify every expected CSV exists, is non-empty, and has a readable header."""
    cfg = config or get_config()
    missing: list[str] = []
    unreadable: list[str] = []
    total_bytes = 0

    for filename in expected_names:
        file_path = cfg.raw_consumption_dir / filename
        if not file_path.exists():
            missing.append(filename)
            continue
        size = file_path.stat().st_size
        total_bytes += size
        if size == 0:
            unreadable.append(filename)
            continue
        try:
            with file_path.open("r", encoding="utf-8", errors="strict") as fh:
                first_line = fh.readline().strip()
                if not first_line:
                    unreadable.append(filename)
        except OSError:
            unreadable.append(filename)
        except UnicodeDecodeError:
            unreadable.append(filename)

    return missing, unreadable, total_bytes


def run_extraction(
    config: IngestionConfig | None = None,
    force: bool = False,
) -> ExtractionSummary:
    """Execute full extraction and verification pipeline and save metadata manifest."""
    cfg = config or get_config()
    extracted_paths, expected_names = extract_consumption_zip(cfg, force=force)
    tariffs_ok = stage_tariffs_excel(cfg, force=force)
    missing, unreadable, total_bytes = verify_extracted_csvs(expected_names, cfg)

    summary = ExtractionSummary(
        extracted_at_utc=datetime.now(timezone.utc).isoformat(),
        zip_path=str(cfg.consumption_zip_path.relative_to(cfg.project_root)),
        zip_size_bytes=cfg.consumption_zip_path.stat().st_size,
        zip_csv_entries=len(expected_names),
        extracted_csv_count=len(extracted_paths),
        missing_csv_files=missing,
        unreadable_csv_files=unreadable,
        total_extracted_bytes=total_bytes,
        tariffs_source_path=str(cfg.tariffs_source_path.relative_to(cfg.project_root)),
        tariffs_raw_path=str(cfg.tariffs_raw_path.relative_to(cfg.project_root)),
        tariffs_verified=tariffs_ok,
    )

    manifest_path = cfg.metadata_dir / "extraction_manifest.json"
    save_json(asdict(summary), manifest_path)
    logger.info(
        "Extraction verified: %d/%d CSVs (%s), missing=%d, unreadable=%d, tariffs=%s",
        summary.extracted_csv_count,
        summary.zip_csv_entries,
        format_bytes(summary.total_extracted_bytes),
        len(summary.missing_csv_files),
        len(summary.unreadable_csv_files),
        summary.tariffs_verified,
    )

    if missing or unreadable or not tariffs_ok:
        raise RuntimeError(
            f"Extraction verification failed: missing={missing}, unreadable={unreadable}, tariffs_ok={tariffs_ok}"
        )

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Extract and verify Low Carbon London CSV files and Tariffs.xlsx."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-extract CSVs and re-copy Tariffs.xlsx even if already present.",
    )
    args = parser.parse_args()
    run_extraction(force=args.force)


if __name__ == "__main__":
    main()
