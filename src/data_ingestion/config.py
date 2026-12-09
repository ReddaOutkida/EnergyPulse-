"""Centralized configuration and path definitions for EnergyPulse data ingestion."""

from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class IngestionConfig:
    """Immutable paths and processing parameters for Phase 1 ingestion."""

    project_root: Path = PROJECT_ROOT
    dataset_dir: Path = PROJECT_ROOT / "dataset"
    consumption_zip_name: str = "Partitioned LCL Data.zip"
    tariffs_excel_name: str = "Tariffs.xlsx"

    raw_consumption_dir: Path = PROJECT_ROOT / "data" / "raw" / "consumption"
    raw_tariffs_dir: Path = PROJECT_ROOT / "data" / "raw" / "tariffs"
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    metadata_dir: Path = PROJECT_ROOT / "data" / "metadata"
    reports_dir: Path = PROJECT_ROOT / "reports" / "data_quality"

    expected_csv_count: int = 168
    chunk_size: int = 200_000

    @property
    def consumption_zip_path(self) -> Path:
        """Return the path to the original consumption ZIP archive."""
        candidate = self.dataset_dir / self.consumption_zip_name
        if candidate.exists():
            return candidate
        zips = sorted(self.dataset_dir.glob("*.zip"))
        if len(zips) == 1:
            return zips[0]
        return candidate

    @property
    def tariffs_source_path(self) -> Path:
        """Return the path to the original Tariffs Excel workbook."""
        return self.dataset_dir / self.tariffs_excel_name

    @property
    def tariffs_raw_path(self) -> Path:
        """Return the path to the working copy of Tariffs.xlsx in data/raw/tariffs/."""
        return self.raw_tariffs_dir / self.tariffs_excel_name


def get_config() -> IngestionConfig:
    """Return the default ingestion configuration."""
    return IngestionConfig()
