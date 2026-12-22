"""Explicit Spark schema definitions derived from Phase 1 metadata contracts."""

from __future__ import annotations

from typing import Any

from src.data_ingestion.utils import load_json

from .config import SparkProcessingConfig, get_spark_config
from .spark_session import ensure_pyspark_on_path

ensure_pyspark_on_path()

from pyspark.sql.types import (  # noqa: E402
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_SPARK_TYPE_MAP = {
    "string": StringType(),
    "timestamp": TimestampType(),
    "double": DoubleType(),
    "int": IntegerType(),
    "integer": IntegerType(),
}


def load_consumption_contract(config: SparkProcessingConfig | None = None) -> dict[str, Any]:
    """Load the verified Phase 1 consumption schema contract JSON."""
    cfg = config or get_spark_config()
    if not cfg.consumption_schema_path.exists():
        raise FileNotFoundError(
            f"Phase 1 consumption schema contract not found: {cfg.consumption_schema_path}"
        )
    return load_json(cfg.consumption_schema_path)


def load_tariffs_contract(config: SparkProcessingConfig | None = None) -> dict[str, Any]:
    """Load the verified Phase 1 tariffs schema contract JSON."""
    cfg = config or get_spark_config()
    if not cfg.tariffs_schema_path.exists():
        raise FileNotFoundError(
            f"Phase 1 tariffs schema contract not found: {cfg.tariffs_schema_path}"
        )
    return load_json(cfg.tariffs_schema_path)


def build_raw_consumption_schema(config: SparkProcessingConfig | None = None) -> StructType:
    """Build explicit all-string StructType matching the raw 4-column CSV headers."""
    contract = load_consumption_contract(config)
    raw_cols = contract["raw_columns"]
    return StructType([StructField(col_name, StringType(), True) for col_name in raw_cols])


def build_curated_consumption_schema(
    config: SparkProcessingConfig | None = None,
    include_partition_cols: bool = True,
) -> StructType:
    """Build explicit curated StructType from Phase 1 standardized_columns."""
    contract = load_consumption_contract(config)
    fields: list[StructField] = []
    for col_def in contract["standardized_columns"]:
        spark_type = _SPARK_TYPE_MAP[col_def["spark_type"].lower()]
        fields.append(
            StructField(
                col_def["name"],
                spark_type,
                bool(col_def.get("nullable", True)),
            )
        )
    if include_partition_cols:
        fields.append(StructField("year", IntegerType(), False))
        fields.append(StructField("month", IntegerType(), False))
    return StructType(fields)


def build_tariffs_schema(config: SparkProcessingConfig | None = None) -> StructType:
    """Build explicit StructType for 2013 ToU tariffs from Phase 1 tariffs_schema.json."""
    contract = load_tariffs_contract(config)
    fields: list[StructField] = []
    for col_def in contract["standardized_columns"]:
        spark_type = _SPARK_TYPE_MAP[col_def["spark_type"].lower()]
        fields.append(
            StructField(
                col_def["name"],
                spark_type,
                bool(col_def.get("nullable", True)),
            )
        )
    return StructType(fields)
