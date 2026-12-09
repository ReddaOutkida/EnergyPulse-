"""Shared logging, file discovery, and serialization utilities."""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any

from .config import IngestionConfig, get_config


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Create or retrieve a formatted console logger."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(level)
    return logger


def ensure_directories(config: IngestionConfig | None = None) -> None:
    """Ensure all required data, metadata, and report directories exist."""
    cfg = config or get_config()
    for directory in (
        cfg.raw_consumption_dir,
        cfg.raw_tariffs_dir,
        cfg.processed_dir,
        cfg.metadata_dir,
        cfg.reports_dir,
    ):
        directory.mkdir(parents=True, exist_ok=True)


def list_consumption_csvs(consumption_dir: Path | None = None) -> list[Path]:
    """Return sorted CSV files in the raw consumption directory."""
    target_dir = consumption_dir or get_config().raw_consumption_dir
    if not target_dir.exists():
        return []
    return sorted(
        (p for p in target_dir.iterdir() if p.is_file() and p.suffix.lower() == ".csv"),
        key=lambda p: p.name,
    )


def format_bytes(size_bytes: int) -> str:
    """Format byte size into a human-readable string."""
    size = float(size_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} PB"


def sha256_file(path: Path, chunk_bytes: int = 1024 * 1024) -> str:
    """Compute SHA-256 checksum of a file without loading it all into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_bytes):
            digest.update(chunk)
    return digest.hexdigest()


def _json_default(obj: Any) -> Any:
    """Fallback JSON encoder for Path, datetime, and numpy/pandas scalars."""
    if isinstance(obj, Path):
        return str(obj)
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    if hasattr(obj, "item"):
        return obj.item()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def save_json(data: Any, output_path: Path) -> Path:
    """Write data to a UTF-8 JSON file, creating parent directories if needed."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False, default=_json_default)
    return output_path


def load_json(input_path: Path) -> Any:
    """Read and parse a UTF-8 JSON file."""
    with input_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)
