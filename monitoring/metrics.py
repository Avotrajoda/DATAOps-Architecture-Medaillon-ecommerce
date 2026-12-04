"""Collecte de métriques de monitoring (volumes, nulls, fraîcheur, taille)."""

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timezone
from functools import reduce
from operator import or_

from pyspark.sql import functions as F

from pipelines.common import (
    BRONZE_DIR,
    GOLD_DIR,
    LOGS_DIR,
    REPORTS_DIR,
    SILVER_DIR,
    TABLES,
    ensure_dirs,
    get_spark,
)

# Clés métier par table (Silver + Gold)
KEY_COLUMNS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "geolocation": ["zip_code_prefix"],
    "dim_customers": ["customer_unique_id"],
    "dim_products": ["product_id"],
    "dim_sellers": ["seller_id"],
    "dim_dates": ["full_date"],
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_payments": ["order_id", "payment_sequential"],
    "fact_reviews": ["review_id"],
    "features_customer_orders": ["customer_unique_id"],
}

# Colonne de fraîcheur
FRESHNESS_COLUMNS = {
    "orders": "order_purchase_timestamp",
    "fact_orders": "order_purchase_timestamp",
}

DELTA_WARN_PCT = 5.0


def _size_mb(path) -> float:
    total = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return round(total / (1024 * 1024), 2)


def _collect(spark, layer, table, path, previous_rows):
    df = spark.read.parquet(str(path))
    rows = df.count()

    key_cols = [c for c in KEY_COLUMNS.get(table, []) if c in df.columns]
    null_keys = None
    if key_cols:
        condition = reduce(or_, [F.col(c).isNull() for c in key_cols])
        null_keys = df.filter(condition).count()

    freshness = None
    fresh_col = FRESHNESS_COLUMNS.get(table)
    if fresh_col and fresh_col in df.columns:
        value = df.agg(F.max(F.col(fresh_col))).first()[0]
        freshness = str(value) if value is not None else None

    delta_pct = None
    if previous_rows not in (None, 0):
        delta_pct = round((rows - previous_rows) / previous_rows * 100, 2)

    status = "OK"
    if delta_pct is not None and abs(delta_pct) > DELTA_WARN_PCT:
        status = "WARN"

    return {
        "layer": layer,
        "table": table,
        "rows": rows,
        "columns": len(df.columns),
        "size_mb": _size_mb(path),
        "null_keys": null_keys,
        "freshness": freshness,
        "row_delta_pct": delta_pct,
        "status": status,
    }


def collect_metrics(spark, previous) -> list[dict]:
    metrics = []

    # Bronze : les dossiers sont nommés d'après les fichiers CSV
    for logical, stem in TABLES.items():
        path = BRONZE_DIR / stem
        if path.exists():
            metrics.append(
                _collect(spark, "bronze", logical, path, previous.get(("bronze", logical)))
            )

    # Silver et Gold : un dossier par table logique
    for layer, base in (("silver", SILVER_DIR), ("gold", GOLD_DIR)):
        for path in sorted(p for p in base.iterdir() if p.is_dir()):
            name = path.name
            metrics.append(
                _collect(spark, layer, name, path, previous.get((layer, name)))
            )

    return metrics


def _load_previous(path) -> dict:
    """Charge les volumes du run précédent pour calculer les variations."""
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {
            (t["layer"], t["table"]): t["rows"]
            for t in data.get("tables", [])
        }
    except (json.JSONDecodeError, KeyError):
        return {}


def main() -> None:
    ensure_dirs()
    json_path = REPORTS_DIR / "monitoring_metrics.json"
    previous = _load_previous(json_path)

    spark = get_spark("Monitoring")
    t0 = time.time()
    try:
        tables = collect_metrics(spark, previous)
        generated_at = datetime.now(timezone.utc).isoformat()

        report = {
            "generated_at": generated_at,
            "duration_s": round(time.time() - t0, 2),
            "totals": {
                "tables": len(tables),
                "rows": sum(t["rows"] for t in tables),
                "warnings": sum(1 for t in tables if t["status"] == "WARN"),
            },
            "tables": tables,
        }

        json_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        csv_path = REPORTS_DIR / "monitoring_metrics.csv"
        fieldnames = [
            "layer", "table", "rows", "columns", "size_mb",
            "null_keys", "freshness", "row_delta_pct", "status",
        ]
        with csv_path.open("w", newline="", encoding="utf-8-sig") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(tables)

        for t in tables:
            print(
                f"[{t['layer']:6s}] {t['table']:28s} "
                f"rows={t['rows']:>8,d} cols={t['columns']:>2d} "
                f"size={t['size_mb']:>7.1f}MB null_keys={t['null_keys']} {t['status']}"
            )

        totals = report["totals"]
        print(
            f"\n[Résumé] {totals['tables']} tables, "
            f"{totals['rows']:,d} lignes, "
            f"{totals['warnings']} avertissement(s) "
            f"en {report['duration_s']}s"
        )

        with (LOGS_DIR / "monitoring.log").open("a", encoding="utf-8") as fh:
            fh.write(
                f"{generated_at} tables={totals['tables']} "
                f"rows={totals['rows']} warnings={totals['warnings']}\n"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()