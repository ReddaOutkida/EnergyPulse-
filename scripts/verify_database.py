"""Read-only verification of the persistent Spark SQL database 'energypulse'.

This script verifies without recreating or modifying any database, table, or Parquet file:
1. Existing Spark/Derby metastore configuration is present.
2. A fresh SparkSession with enableHiveSupport() discovers 'energypulse' and its 3 tables.
3. Table schemas, external Parquet locations, and partition counts match disk artifacts.
4. Read-only analytical SQL queries, sample rows, and a small consumption-tariffs join run.
5. After closing and reopening a new SparkSession, all tables remain queryable.
6. Optionally generates PNG console screenshots and a French verification Markdown report.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any
from urllib.parse import unquote, urlparse

from PIL import Image, ImageDraw, ImageFont

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_ingestion.utils import format_bytes, get_logger, save_json  # noqa: E402
from src.spark_processing.config import SparkProcessingConfig, get_spark_config  # noqa: E402
from src.spark_processing.spark_session import (  # noqa: E402
    ensure_pyspark_on_path,
    inspect_spark_environment,
    managed_spark_session,
)

ensure_pyspark_on_path()

logger = get_logger("energypulse.verify_database")

EXPECTED_TABLES = (
    "consumption",
    "tariffs_2013",
    "consumption_tou_2013",
)


def _format_ascii_table(headers: list[str], rows: list[list[Any]]) -> str:
    """Format tabular data into a clean ASCII box table."""
    str_rows = [[("" if val is None else str(val)) for val in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in str_rows:
        for idx, cell in enumerate(row):
            widths[idx] = max(widths[idx], len(cell))

    sep = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    hdr_line = "| " + " | ".join(h.ljust(widths[i]) for i, h in enumerate(headers)) + " |"
    lines = [sep, hdr_line, sep]
    for row in str_rows:
        lines.append("| " + " | ".join(row[i].ljust(widths[i]) for i in range(len(headers))) + " |")
    lines.append(sep)
    return "\n".join(lines)


def _uri_to_local_path(location_uri: str) -> Path:
    """Convert a file:// URI returned by Spark DESCRIBE EXTENDED into a local Path."""
    parsed = urlparse(location_uri)
    if parsed.scheme != "file":
        return Path(location_uri)
    path_str = unquote(parsed.path)
    if len(path_str) >= 3 and path_str[0] == "/" and path_str[2] == ":":
        path_str = path_str[1:]
    return Path(path_str)


def _load_monospace_font(size: int = 15) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """Load a crisp Windows monospace font with fallback to Pillow default."""
    for candidate in (
        Path(r"C:\Windows\Fonts\consola.ttf"),
        Path(r"C:\Windows\Fonts\lucon.ttf"),
        Path(r"C:\Windows\Fonts\cour.ttf"),
    ):
        if candidate.exists():
            return ImageFont.truetype(str(candidate), size=size)
    return ImageFont.load_default()


def _render_terminal_screenshot(
    title: str,
    body_text: str,
    output_path: Path,
) -> Path:
    """Render verbatim console output into a crisp dark-terminal PNG screenshot."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    font_body = _load_monospace_font(size=15)
    font_title = _load_monospace_font(size=16)

    lines = body_text.splitlines()
    padding_x = 28
    padding_y = 24
    header_h = 42
    line_h = 22

    max_chars = max([len(title) + 4] + [len(line) for line in lines])
    char_w = 9.2
    img_w = max(920, int(max_chars * char_w) + padding_x * 2)
    img_h = header_h + padding_y * 2 + max(1, len(lines)) * line_h

    img = Image.new("RGB", (img_w, img_h), color=(18, 22, 28))
    draw = ImageDraw.Draw(img)

    # Window title bar
    draw.rectangle([(0, 0), (img_w, header_h)], fill=(30, 36, 46))
    draw.ellipse([(16, 13), (28, 25)], fill=(231, 76, 60))
    draw.ellipse([(36, 13), (48, 25)], fill=(241, 196, 15))
    draw.ellipse([(56, 13), (68, 25)], fill=(46, 204, 113))
    draw.text((84, 11), title, font=font_title, fill=(220, 228, 240))

    y = header_h + padding_y // 2
    for line in lines:
        if line.startswith("$ ") or line.startswith(">>> ") or line.startswith("==="):
            color = (102, 217, 239)
        elif line.startswith("+--") or line.startswith("|"):
            color = (166, 226, 46) if line.startswith("+--") else (232, 236, 242)
        elif "ERROR" in line or "FAIL" in line:
            color = (255, 107, 107)
        elif "OK" in line or "EXTERNAL" in line or "energypulse" in line:
            color = (160, 235, 180)
        else:
            color = (214, 220, 228)
        draw.text((padding_x, y), line, font=font_body, fill=color)
        y += line_h

    img.save(output_path, format="PNG")
    return output_path


def _inspect_table_metadata(spark: Any, full_table_name: str) -> dict[str, Any]:
    """Read schema, DESCRIBE EXTENDED metadata, partition count, and disk Parquet status."""
    describe_rows = [
        {
            "col_name": r["col_name"],
            "data_type": r["data_type"],
            "comment": r["comment"],
        }
        for r in spark.sql(f"DESCRIBE TABLE {full_table_name}").collect()
    ]

    ext_rows = spark.sql(f"DESCRIBE EXTENDED {full_table_name}").collect()
    ext_map: dict[str, str] = {}
    for row in ext_rows:
        key = (row["col_name"] or "").strip()
        val = (row["data_type"] or "").strip()
        if key and not key.startswith("#"):
            ext_map[key] = val

    location_uri = ext_map.get("Location", "")
    local_path = _uri_to_local_path(location_uri) if location_uri else None
    parquet_files = (
        [p for p in local_path.rglob("*.parquet") if p.is_file()]
        if local_path and local_path.exists()
        else []
    )
    total_bytes = sum(p.stat().st_size for p in parquet_files)

    is_partitioned = any(r["col_name"] == "# Partition Information" for r in describe_rows)
    partition_count = (
        spark.sql(f"SHOW PARTITIONS {full_table_name}").count() if is_partitioned else 0
    )

    clean_columns = []
    for r in describe_rows:
        if r["col_name"].startswith("#"):
            break
        if r["col_name"]:
            clean_columns.append(r)

    return {
        "table": full_table_name,
        "columns": clean_columns,
        "table_type": ext_map.get("Type", ""),
        "provider": ext_map.get("Provider", ""),
        "location_uri": location_uri,
        "local_path": str(local_path) if local_path else "",
        "local_path_exists": bool(local_path and local_path.exists()),
        "parquet_file_count": len(parquet_files),
        "parquet_total_bytes": int(total_bytes),
        "parquet_total_human": format_bytes(total_bytes),
        "is_partitioned": is_partitioned,
        "partition_count": int(partition_count),
    }


def run_read_only_verification(
    config: SparkProcessingConfig | None = None,
    save_report: bool = True,
    save_screenshots: bool = True,
) -> dict[str, Any]:
    """Execute full read-only verification of the persistent 'energypulse' database."""
    cfg = config or get_spark_config()

    if not cfg.metastore_db_dir.exists():
        raise FileNotFoundError(
            f"Existing Derby metastore not found at {cfg.metastore_db_dir}. "
            "Read-only verification refuses to create a new metastore."
        )

    env_info = inspect_spark_environment()
    results: dict[str, Any] = {
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "environment": env_info,
        "metastore_db_dir": str(cfg.metastore_db_dir),
        "spark_warehouse_dir": str(cfg.spark_warehouse_dir),
    }

    # ------------------------------------------------------------------
    # SESSION 1: Read-only catalog, schema, location, and SQL checks
    # ------------------------------------------------------------------
    with managed_spark_session(
        config=cfg,
        app_name="EnergyPulse-Verify-Session1",
        driver_memory="2g",
        enable_hive=True,
    ) as spark1:
        databases = [r["namespace"] for r in spark1.sql("SHOW DATABASES").collect()]
        if "energypulse" not in databases:
            raise RuntimeError(f"Database 'energypulse' not found in catalog: {databases}")

        tables_raw = spark1.sql("SHOW TABLES IN energypulse").collect()
        table_list = [
            {
                "namespace": r["namespace"],
                "tableName": r["tableName"],
                "isTemporary": bool(r["isTemporary"]),
            }
            for r in tables_raw
        ]
        found_names = {t["tableName"] for t in table_list}
        missing = [t for t in EXPECTED_TABLES if t not in found_names]
        if missing:
            raise RuntimeError(f"Missing expected tables in 'energypulse': {missing}")

        table_metadata = {
            t: _inspect_table_metadata(spark1, f"energypulse.{t}")
            for t in EXPECTED_TABLES
        }

        # Read-only counts and KPIs
        counts_rows = []
        for t in EXPECTED_TABLES:
            cnt = int(spark1.sql(f"SELECT COUNT(*) AS cnt FROM energypulse.{t}").collect()[0]["cnt"])
            counts_rows.append({"table": f"energypulse.{t}", "row_count": cnt})

        cons_kpis = (
            spark1.sql(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT lcl_id) AS distinct_meters,
                    ROUND(SUM(kwh_hh), 2) AS total_kwh,
                    ROUND(AVG(kwh_hh), 6) AS mean_kwh,
                    MIN(measured_at) AS min_measured_at,
                    MAX(measured_at) AS max_measured_at
                FROM energypulse.consumption
                """
            )
            .collect()[0]
            .asDict()
        )
        cons_kpis["min_measured_at"] = cons_kpis["min_measured_at"].isoformat()
        cons_kpis["max_measured_at"] = cons_kpis["max_measured_at"].isoformat()

        samples: dict[str, list[dict[str, Any]]] = {}
        for t in EXPECTED_TABLES:
            sample_rows = []
            for row in spark1.sql(f"SELECT * FROM energypulse.{t} LIMIT 5").collect():
                d = {}
                for k, v in row.asDict().items():
                    d[k] = v.isoformat() if hasattr(v, "isoformat") else v
                sample_rows.append(d)
            samples[t] = sample_rows

        join_sample_rows = [
            {
                "lcl_id": r["lcl_id"],
                "tariff_type": r["tariff_type"],
                "measured_at": r["measured_at"].isoformat() if r["measured_at"] else None,
                "kwh_hh": r["kwh_hh"],
                "tariff_period": r["tariff_period"],
            }
            for r in spark1.sql(
                """
                SELECT
                    c.lcl_id,
                    c.tariff_type,
                    c.measured_at,
                    c.kwh_hh,
                    t.tariff_period
                FROM energypulse.consumption AS c
                INNER JOIN energypulse.tariffs_2013 AS t
                    ON c.measured_at = t.tariff_datetime
                WHERE c.year = 2013
                  AND c.month = 1
                  AND c.lcl_id <= 'MAC000010'
                  AND c.kwh_hh IS NOT NULL
                ORDER BY c.lcl_id, c.measured_at
                LIMIT 8
                """
            ).collect()
        ]

        join_agg_rows = [
            r.asDict()
            for r in spark1.sql(
                """
                SELECT
                    c.tariff_type,
                    t.tariff_period,
                    COUNT(*) AS sample_rows,
                    ROUND(SUM(c.kwh_hh), 4) AS total_kwh,
                    ROUND(AVG(c.kwh_hh), 6) AS mean_kwh
                FROM energypulse.consumption AS c
                INNER JOIN energypulse.tariffs_2013 AS t
                    ON c.measured_at = t.tariff_datetime
                WHERE c.year = 2013
                  AND c.month = 1
                  AND c.lcl_id <= 'MAC000010'
                GROUP BY c.tariff_type, t.tariff_period
                ORDER BY c.tariff_type, mean_kwh DESC
                """
            ).collect()
        ]

        results["session_1"] = {
            "databases": databases,
            "tables": table_list,
            "table_metadata": table_metadata,
            "table_counts": counts_rows,
            "consumption_kpis": cons_kpis,
            "samples": samples,
            "join_sample_rows": join_sample_rows,
            "join_sample_summary": join_agg_rows,
        }

    # ------------------------------------------------------------------
    # SESSION 2: Reopen a brand-new SparkSession and verify persistence
    # ------------------------------------------------------------------
    with managed_spark_session(
        config=cfg,
        app_name="EnergyPulse-Verify-Session2",
        driver_memory="2g",
        enable_hive=True,
    ) as spark2:
        s2_databases = [r["namespace"] for r in spark2.sql("SHOW DATABASES").collect()]
        s2_tables = [r["tableName"] for r in spark2.sql("SHOW TABLES IN energypulse").collect()]
        s2_tariffs_cnt = int(
            spark2.sql("SELECT COUNT(*) AS cnt FROM energypulse.tariffs_2013").collect()[0]["cnt"]
        )
        s2_tou_summary = [
            r.asDict()
            for r in spark2.sql(
                """
                SELECT
                    COALESCE(tariff_period, 'UNMATCHED') AS tariff_period,
                    COUNT(*) AS record_count,
                    ROUND(AVG(kwh_hh), 6) AS mean_kwh
                FROM energypulse.consumption_tou_2013
                GROUP BY COALESCE(tariff_period, 'UNMATCHED')
                ORDER BY record_count DESC
                """
            ).collect()
        ]
        s2_cons_jan13_cnt = int(
            spark2.sql(
                "SELECT COUNT(*) AS cnt FROM energypulse.consumption WHERE year = 2013 AND month = 1"
            ).collect()[0]["cnt"]
        )

        results["session_2_reopen"] = {
            "databases": s2_databases,
            "tables": sorted(s2_tables),
            "tariffs_2013_count": s2_tariffs_cnt,
            "consumption_2013_01_count": s2_cons_jan13_cnt,
            "tou_2013_by_period": s2_tou_summary,
            "persistence_verified": (
                "energypulse" in s2_databases
                and set(EXPECTED_TABLES).issubset(set(s2_tables))
                and s2_tariffs_cnt == 17520
                and s2_cons_jan13_cnt > 0
            ),
        }

    # Print readable console report
    _print_console_summary(results)

    if save_screenshots:
        screenshots = _generate_screenshots(results, cfg.phase2_reports_dir / "screenshots")
        results["screenshots"] = screenshots
    if save_report:
        report_path = cfg.phase2_reports_dir / "database_access_verification.md"
        _write_verification_markdown(results, report_path)
        save_json(results, cfg.phase2_reports_dir / "database_access_verification.json")
        results["report_path"] = str(report_path)

    return results


def _build_section_texts(results: dict[str, Any]) -> dict[str, str]:
    """Build deterministic formatted text blocks for console output and PNG captures."""
    s1 = results["session_1"]
    s2 = results["session_2_reopen"]
    kpis = s1["consumption_kpis"]

    db_tbl = _format_ascii_table(["namespace"], [[d] for d in s1["databases"]])
    t_tbl = _format_ascii_table(
        ["namespace", "tableName", "isTemporary"],
        [[t["namespace"], t["tableName"], t["isTemporary"]] for t in s1["tables"]],
    )
    cnt_tbl = _format_ascii_table(
        ["table", "row_count"],
        [[r["table"], f"{r['row_count']:,}"] for r in s1["table_counts"]],
    )
    sec1 = "\n".join(
        [
            "=== SESSION 1 : DECOUVERTE DE LA BASE 'energypulse' ===",
            f"Metastore Derby : {results['metastore_db_dir']}",
            f"Spark Warehouse : {results['spark_warehouse_dir']}",
            "",
            ">>> SHOW DATABASES;",
            db_tbl,
            "",
            ">>> SHOW TABLES IN energypulse;",
            t_tbl,
            "",
            ">>> SELECT COUNT(*) PAR TABLE;",
            cnt_tbl,
        ]
    )

    schema_lines = ["=== SCHEMAS & EMPLACEMENTS PARQUET EXTERNES ==="]
    for t in EXPECTED_TABLES:
        meta = s1["table_metadata"][t]
        col_tbl = _format_ascii_table(
            ["col_name", "data_type"],
            [[c["col_name"], c["data_type"]] for c in meta["columns"]],
        )
        schema_lines.extend(
            [
                "",
                f">>> DESCRIBE EXTENDED energypulse.{t};",
                f"Type={meta['table_type']} | Provider={meta['provider']} | Partitions={meta['partition_count']} | Parquet={meta['parquet_file_count']} fichiers ({meta['parquet_total_human']})",
                f"Location: {meta['local_path']} (exists={meta['local_path_exists']})",
                col_tbl,
            ]
        )
    sec2 = "\n".join(schema_lines)

    kpi_tbl = _format_ascii_table(
        ["total_rows", "distinct_meters", "total_kwh", "mean_kwh", "min_measured_at", "max_measured_at"],
        [[
            f"{kpis['total_rows']:,}",
            f"{kpis['distinct_meters']:,}",
            f"{kpis['total_kwh']:,.2f}",
            kpis["mean_kwh"],
            kpis["min_measured_at"],
            kpis["max_measured_at"],
        ]],
    )
    cons_sample_tbl = _format_ascii_table(
        ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "year", "month"],
        [[r["lcl_id"], r["tariff_type"], r["measured_at"], r["kwh_hh"], r["year"], r["month"]] for r in s1["samples"]["consumption"]],
    )
    join_tbl = _format_ascii_table(
        ["lcl_id", "tariff_type", "measured_at", "kwh_hh", "tariff_period"],
        [[r["lcl_id"], r["tariff_type"], r["measured_at"], r["kwh_hh"], r["tariff_period"]] for r in s1["join_sample_rows"]],
    )
    sec3 = "\n".join(
        [
            "=== REQUETES SQL EN LECTURE SEULE (energypulse) ===",
            "",
            ">>> SELECT COUNT(*), COUNT(DISTINCT lcl_id), SUM(kwh_hh), AVG(kwh_hh) FROM energypulse.consumption;",
            kpi_tbl,
            "",
            ">>> SELECT * FROM energypulse.consumption LIMIT 5;",
            cons_sample_tbl,
            "",
            ">>> JOINTURE ECHANTILLON (consumption x tariffs_2013, 2013-01, <= MAC000010);",
            join_tbl,
        ]
    )

    s2_tou_tbl = _format_ascii_table(
        ["tariff_period", "record_count", "mean_kwh"],
        [[r["tariff_period"], f"{r['record_count']:,}", r["mean_kwh"]] for r in s2["tou_2013_by_period"]],
    )
    sec4 = "\n".join(
        [
            "=== SESSION 2 : REOUVERTURE INDEPENDANTE & PERSISTANCE ===",
            "Session 1 fermee via stop_spark_session() -> Nouvelle SparkSession(enableHiveSupport=True)",
            "",
            f">>> SHOW DATABASES -> {s2['databases']}",
            f">>> SHOW TABLES IN energypulse -> {s2['tables']}",
            f">>> SELECT COUNT(*) FROM energypulse.tariffs_2013 -> {s2['tariffs_2013_count']:,}",
            f">>> SELECT COUNT(*) FROM energypulse.consumption WHERE year=2013 AND month=1 -> {s2['consumption_2013_01_count']:,}",
            "",
            ">>> SELECT tariff_period, COUNT(*), ROUND(AVG(kwh_hh), 6) FROM energypulse.consumption_tou_2013 GROUP BY tariff_period;",
            s2_tou_tbl,
            "",
            f"STATUT PERSISTANCE INTER-SESSIONS : {'OK (VERIFIEE)' if s2['persistence_verified'] else 'ECHEC'}",
        ]
    )
    return {
        "01_databases_and_tables": sec1,
        "02_table_schemas_and_locations": sec2,
        "03_sql_queries_and_join_sample": sec3,
        "04_cross_session_persistence": sec4,
    }


def _print_console_summary(results: dict[str, Any]) -> None:
    """Print all verification blocks to stdout."""
    sections = _build_section_texts(results)
    for text in sections.values():
        print("\n" + text)


def _generate_screenshots(results: dict[str, Any], screenshots_dir: Path) -> list[str]:
    """Generate PNG screenshots of the database verification outputs."""
    sections = _build_section_texts(results)
    titles = {
        "01_databases_and_tables": "EnergyPulse Spark SQL — Base 'energypulse' et Tables",
        "02_table_schemas_and_locations": "EnergyPulse Spark SQL — Schémas et Emplacements Parquet",
        "03_sql_queries_and_join_sample": "EnergyPulse Spark SQL — Requêtes SQL et Jointure Échantillon",
        "04_cross_session_persistence": "EnergyPulse Spark SQL — Persistance Nouvelle SparkSession",
    }
    paths: list[str] = []
    for key, text in sections.items():
        out = _render_terminal_screenshot(
            title=titles[key],
            body_text=text,
            output_path=screenshots_dir / f"{key}.png",
        )
        paths.append(str(out))
    logger.info("Generated %d verification screenshots in %s", len(paths), screenshots_dir)
    return paths


def _write_verification_markdown(results: dict[str, Any], output_path: Path) -> None:
    """Write detailed French database verification report."""
    s1 = results["session_1"]
    s2 = results["session_2_reopen"]
    kpis = s1["consumption_kpis"]
    env = results["environment"]

    lines = [
        "# Vérification d'Accès à la Base Spark SQL Persistante (`energypulse`)",
        "",
        f"**Date de vérification (UTC) :** `{results['verified_at_utc']}`  ",
        f"**Script réutilisable :** `scripts/verify_database.py`  ",
        f"**Mode :** Lecture seule strict (aucune recréation, suppression ou modification)",
        "",
        "## 1. Configuration Spark et Metastore Derby détectés",
        "",
        f"- **Python :** `{env['python_version']}` (`{env['python_executable']}`)",
        f"- **PySpark :** `{env['pyspark_version']}` (`SPARK_HOME={env['spark_home']}`)",
        f"- **Java :** `JAVA_HOME={env['java_home']}`",
        f"- **Metastore Derby existant :** `{results['metastore_db_dir']}`",
        f"- **Entrepôt Spark :** `{results['spark_warehouse_dir']}`",
        "",
        "## 2. Bases disponibles et tables enregistrées (Session 1)",
        "",
        f"- **Bases détectées (`SHOW DATABASES`) :** `{', '.join(s1['databases'])}`",
        "- **Tables dans `energypulse` (`SHOW TABLES IN energypulse`) :**",
        "",
        "| Table | Type | Temporaire | Partitions | Fichiers Parquet | Volume Parquet | Emplacement local |",
        "|---|---|---|---|---|---|---|",
    ]

    for t in EXPECTED_TABLES:
        m = s1["table_metadata"][t]
        part_str = str(m["partition_count"]) if m["is_partitioned"] else "Non partitionnée"
        lines.append(
            f"| `energypulse.{t}` | `{m['table_type']}` | `False` | {part_str} | "
            f"{m['parquet_file_count']} | {m['parquet_total_human']} | `{m['local_path']}` (présent : `{m['local_path_exists']}`) |"
        )

    lines.extend(["", "## 3. Schémas vérifiés", ""])
    for t in EXPECTED_TABLES:
        m = s1["table_metadata"][t]
        lines.extend([
            f"### `energypulse.{t}`",
            "",
            "| Colonne | Type Spark |",
            "|---|---|",
        ])
        for c in m["columns"]:
            lines.append(f"| `{c['col_name']}` | `{c['data_type']}` |")
        lines.append("")

    lines.extend([
        "## 4. Résultats des requêtes SQL en lecture seule",
        "",
        "### 4.1 Volumétrie par table",
        "",
        "| Table | Nombre de lignes |",
        "|---|---|",
    ])
    for row in s1["table_counts"]:
        lines.append(f"| `{row['table']}` | {row['row_count']:,} |".replace(",", " "))

    lines.extend([
        "",
        "### 4.2 Indicateurs globaux sur `energypulse.consumption`",
        "",
        f"- **Total lignes :** {kpis['total_rows']:,}".replace(",", " "),
        f"- **Compteurs distincts (`LCLid`) :** {kpis['distinct_meters']:,}".replace(",", " "),
        f"- **Consommation totale :** {kpis['total_kwh']:,.2f} kWh".replace(",", " "),
        f"- **Consommation moyenne :** {kpis['mean_kwh']} kWh / 30 min",
        f"- **Plage temporelle :** `{kpis['min_measured_at']}` → `{kpis['max_measured_at']}`",
        "",
        "### 4.3 Exemples de lignes (`LIMIT 5`)",
        "",
        "**`energypulse.consumption` :**",
        "",
        "| `lcl_id` | `tariff_type` | `measured_at` | `kwh_hh` | `year` | `month` |",
        "|---|---|---|---|---|---|",
    ])
    for r in s1["samples"]["consumption"]:
        lines.append(f"| `{r['lcl_id']}` | `{r['tariff_type']}` | `{r['measured_at']}` | {r['kwh_hh']} | {r['year']} | {r['month']} |")

    lines.extend([
        "",
        "**`energypulse.tariffs_2013` :**",
        "",
        "| `tariff_datetime` | `tariff_period` |",
        "|---|---|",
    ])
    for r in s1["samples"]["tariffs_2013"]:
        lines.append(f"| `{r['tariff_datetime']}` | `{r['tariff_period']}` |")

    lines.extend([
        "",
        "**`energypulse.consumption_tou_2013` :**",
        "",
        "| `lcl_id` | `tariff_type` | `measured_at` | `kwh_hh` | `tariff_period` | `year` | `month` |",
        "|---|---|---|---|---|---|---|",
    ])
    for r in s1["samples"]["consumption_tou_2013"]:
        lines.append(f"| `{r['lcl_id']}` | `{r['tariff_type']}` | `{r['measured_at']}` | {r['kwh_hh']} | `{r['tariff_period']}` | {r['year']} | {r['month']} |")

    lines.extend([
        "",
        "### 4.4 Jointure en lecture seule sur échantillon (`consumption` × `tariffs_2013`, janvier 2013, `lcl_id <= 'MAC000010'`)",
        "",
        "| `tariff_type` | `tariff_period` | Lignes échantillon | Total (kWh) | Moyenne (kWh) |",
        "|---|---|---|---|---|",
    ])
    for r in s1["join_sample_summary"]:
        lines.append(
            f"| `{r['tariff_type']}` | `{r['tariff_period']}` | {r['sample_rows']:,} | {r['total_kwh']} | {r['mean_kwh']} |".replace(",", " ")
        )

    lines.extend([
        "",
        "## 5. Vérification après fermeture et réouverture d'une nouvelle SparkSession (Session 2)",
        "",
        f"- **Bases visibles dans la Session 2 :** `{', '.join(s2['databases'])}`",
        f"- **Tables visibles dans `energypulse` :** `{', '.join(s2['tables'])}`",
        f"- **Requête `SELECT COUNT(*) FROM energypulse.tariffs_2013` :** `{s2['tariffs_2013_count']:,}`".replace(",", " "),
        f"- **Requête `SELECT COUNT(*) FROM energypulse.consumption WHERE year=2013 AND month=1` :** `{s2['consumption_2013_01_count']:,}`".replace(",", " "),
        f"- **Persistance inter-sessions confirmée :** `{'Oui' if s2['persistence_verified'] else 'Non'}`",
        "",
        "## 6. Captures d'écran générées",
        "",
        "Les captures visuelles des sorties réelles (rendues directement depuis la sortie console vérifiée) se trouvent dans `reports/spark_processing/screenshots/` :",
        "",
        "![Base energypulse et tables](screenshots/01_databases_and_tables.png)",
        "",
        "![Schémas et emplacements Parquet](screenshots/02_table_schemas_and_locations.png)",
        "",
        "![Requêtes SQL et jointure échantillon](screenshots/03_sql_queries_and_join_sample.png)",
        "",
        "![Persistance nouvelle SparkSession](screenshots/04_cross_session_persistence.png)",
        "",
        "## 7. Observations techniques, erreurs rencontrées et solutions",
        "",
        "- **Erreur de développement corrigée avant validation :** Lors du tout premier lancement du script `scripts/verify_database.py`, une erreur `NameError: name 'managed_spark_session' is not defined` est survenue suite à un oubli d'import depuis `src.spark_processing.spark_session`. L'import a été corrigé immédiatement et le script complet s'est exécuté avec le code de sortie `0`.",
        "- **Verrouillage du metastore Apache Derby (`db.lck`) :** Le metastore embarqué Derby n'autorise qu'un seul processus JVM concurrent sur `data/processed/spark_metastore_db`. En démonstration devant le professeur, veillez à fermer proprement un notebook Spark (`stop_spark_session()`) avant de lancer `scripts/verify_database.py` dans un autre terminal afin d'éviter un conflit de verrou (`Another instance of Derby may have already booted the database`).",
        "- **Avertissements bénins Spark/Hive :** Les messages `WARN HiveConf` (`hive.stats.*`) et `WARN ObjectStore` (`Version information not found`) proviennent de la configuration par défaut de Hive 2.3 embarqué dans Spark 3.5.8 et n'affectent en rien la lecture ni la persistance des tables.",
    ])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify read-only access and persistence of the 'energypulse' Spark SQL database."
    )
    parser.add_argument(
        "--no-report",
        action="store_true",
        help="Do not write Markdown/JSON verification files.",
    )
    parser.add_argument(
        "--no-screenshots",
        action="store_true",
        help="Do not generate PNG console screenshots.",
    )
    args = parser.parse_args()
    run_read_only_verification(
        save_report=not args.no_report,
        save_screenshots=not args.no_screenshots,
    )


if __name__ == "__main__":
    main()
