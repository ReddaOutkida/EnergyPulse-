"""Inspect the complementary Tariffs.xlsx workbook using OpenPyXL and Pandas."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import openpyxl
import pandas as pd

from .config import IngestionConfig, get_config
from .utils import ensure_directories, get_logger, save_json

logger = get_logger("energypulse.inspect_tariffs")


def inspect_tariffs_workbook(config: IngestionConfig | None = None) -> dict[str, Any]:
    """Inspect sheets, schema, types, completeness, and tariff categories of Tariffs.xlsx."""
    cfg = config or get_config()
    ensure_directories(cfg)

    tariffs_path = cfg.tariffs_raw_path
    if not tariffs_path.exists():
        tariffs_path = cfg.tariffs_source_path
    if not tariffs_path.exists():
        raise FileNotFoundError(f"Tariffs workbook not found at {cfg.tariffs_raw_path} or {cfg.tariffs_source_path}")

    logger.info("Inspecting tariffs workbook: %s", tariffs_path)

    wb = openpyxl.load_workbook(tariffs_path, read_only=True, data_only=True)
    sheet_names = list(wb.sheetnames)
    sheet_overview: dict[str, dict[str, Any]] = {}
    for sheet in sheet_names:
        ws = wb[sheet]
        sheet_overview[sheet] = {
            "max_row": ws.max_row,
            "max_column": ws.max_column,
        }
    wb.close()

    sheets_details: dict[str, Any] = {}
    primary_sheet: str | None = None
    primary_df: pd.DataFrame | None = None

    for sheet in sheet_names:
        df = pd.read_excel(tariffs_path, sheet_name=sheet, engine="openpyxl")
        if df.empty and len(df.columns) == 0:
            sheets_details[sheet] = {
                "is_empty": True,
                "row_count": 0,
                "column_count": 0,
                "columns": [],
            }
            continue

        if primary_sheet is None:
            primary_sheet = sheet
            primary_df = df

        missing_counts = {col: int(df[col].isna().sum()) for col in df.columns}
        missing_pct = {
            col: round(float(df[col].isna().mean() * 100.0), 4) for col in df.columns
        }

        sheet_info: dict[str, Any] = {
            "is_empty": False,
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "columns": list(df.columns),
            "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
            "missing_counts": missing_counts,
            "missing_percentages": missing_pct,
            "exact_duplicate_rows": int(df.duplicated().sum()),
            "first_5_records": df.head(5).to_dict(orient="records"),
            "last_5_records": df.tail(5).to_dict(orient="records"),
        }

        if "TariffDateTime" in df.columns:
            dt_series = pd.to_datetime(df["TariffDateTime"], errors="coerce")
            sorted_dt = dt_series.dropna().sort_values()
            diffs = sorted_dt.diff().dropna()
            sheet_info["datetime_analysis"] = {
                "unparseable_count": int(dt_series.isna().sum()),
                "duplicate_timestamps": int(dt_series.duplicated().sum()),
                "min_datetime": sorted_dt.min().isoformat() if not sorted_dt.empty else None,
                "max_datetime": sorted_dt.max().isoformat() if not sorted_dt.empty else None,
                "distinct_timestamps": int(sorted_dt.nunique()),
                "interval_counts": {str(k): int(v) for k, v in diffs.value_counts().items()},
                "is_complete_2013_half_hourly": (
                    int(len(sorted_dt)) == 17520
                    and int(dt_series.duplicated().sum()) == 0
                    and len(diffs.unique()) == 1
                    and str(diffs.iloc[0]) == "0 days 00:30:00"
                ),
            }

        if "Tariff" in df.columns:
            vc = df["Tariff"].value_counts(dropna=False)
            total = len(df)
            sheet_info["tariff_categories"] = {
                str(cat): {
                    "count": int(cnt),
                    "percentage": round(float(cnt / total * 100.0), 4) if total else 0.0,
                }
                for cat, cnt in vc.items()
            }

        sheets_details[sheet] = sheet_info

    relationship_notes = {
        "temporal_coverage": "Strictly calendar year 2013 (2013-01-01 00:00:00 to 2013-12-31 23:30:00) at 30-minute granularity.",
        "consumption_granularity_match": "Matches the 30-minute DateTime intervals of the Low Carbon London smart-meter readings.",
        "applicable_meters": "Designed for Time-of-Use (stdorToU == 'ToU') dynamic tariff trial meters; standard flat-tariff ('Std') meters are not governed by dynamic ToU price signals.",
        "join_constraints": [
            "Consumption data spans late 2011 to early 2014, whereas Tariffs.xlsx only covers 2013.",
            "Records outside 2013 cannot be directly matched to a 2013 tariff entry.",
            "Future Spark enrichment should perform a left join on 2013 timestamps and restrict tariff-impact analyses to 2013 (and distinguish Std vs ToU meters).",
        ],
    }

    report: dict[str, Any] = {
        "file_path": str(tariffs_path.relative_to(cfg.project_root)),
        "file_size_bytes": int(tariffs_path.stat().st_size),
        "sheet_names": sheet_names,
        "openpyxl_overview": sheet_overview,
        "primary_sheet": primary_sheet,
        "sheets": sheets_details,
        "relationship_to_consumption": relationship_notes,
    }

    json_path = cfg.reports_dir / "tariffs_inspection.json"
    save_json(report, json_path)
    _write_tariffs_markdown(report, cfg.reports_dir / "tariffs_inspection.md")
    logger.info("Tariffs inspection saved to %s", json_path)

    if primary_df is not None:
        logger.info(
            "Primary sheet '%s': %d rows x %d cols, categories=%s",
            primary_sheet,
            len(primary_df),
            len(primary_df.columns),
            list(sheets_details[primary_sheet].get("tariff_categories", {}).keys()),
        )
    return report


def _write_tariffs_markdown(report: dict[str, Any], output_path: Path) -> None:
    """Generate a concise French Markdown summary of the Tariffs.xlsx inspection."""
    primary = report["primary_sheet"]
    details = report["sheets"][primary]
    dt_info = details.get("datetime_analysis", {})
    cats = details.get("tariff_categories", {})

    lines = [
        "# Inspection du fichier complémentaire `Tariffs.xlsx`",
        "",
        f"- **Fichier analysé :** `{report['file_path']}` ({report['file_size_bytes']} octets)",
        f"- **Feuilles détectées :** {', '.join(f'`{s}`' for s in report['sheet_names'])}",
        f"- **Feuille principale exploitée :** `{primary}` ({details['row_count']} lignes × {details['column_count']} colonnes)",
        f"- **Feuilles vides :** {', '.join(s for s, d in report['sheets'].items() if d.get('is_empty')) or 'Aucune'}",
        "",
        "## Schéma et types détectés",
        "",
        "| Colonne | Type Pandas | Valeurs manquantes | % manquant |",
        "|---|---|---|---|",
    ]
    for col in details["columns"]:
        lines.append(
            f"| `{col}` | `{details['dtypes'][col]}` | {details['missing_counts'][col]} | {details['missing_percentages'][col]}% |"
        )

    lines.extend([
        "",
        "## Couverture temporelle et complétude",
        "",
        f"- **Début :** `{dt_info.get('min_datetime')}`",
        f"- **Fin :** `{dt_info.get('max_datetime')}`",
        f"- **Horodatages distincts :** {dt_info.get('distinct_timestamps')}",
        f"- **Doublons temporels :** {dt_info.get('duplicate_timestamps')}",
        f"- **Grille 30 min complète sur 2013 (17 520 pas) :** {'Oui' if dt_info.get('is_complete_2013_half_hourly') else 'Non'}",
        "",
        "## Catégories tarifaires (`Tariff`)",
        "",
        "| Catégorie | Nombre d'intervalles | Pourcentage |",
        "|---|---|---|",
    ])
    for cat, info in cats.items():
        lines.append(f"| `{cat}` | {info['count']} | {info['percentage']}% |")

    lines.extend([
        "",
        "## Relation avec les données de consommation",
        "",
        f"- {report['relationship_to_consumption']['temporal_coverage']}",
        f"- {report['relationship_to_consumption']['consumption_granularity_match']}",
        f"- {report['relationship_to_consumption']['applicable_meters']}",
    ])
    for note in report["relationship_to_consumption"]["join_constraints"]:
        lines.append(f"- {note}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect Tariffs.xlsx workbook.")
    parser.parse_args()
    inspect_tariffs_workbook()


if __name__ == "__main__":
    main()
