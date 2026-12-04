"""Contrôles qualité des couches Silver et Gold."""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from pipelines.common import (
    GOLD_DIR,
    REPORTS_DIR,
    SILVER_DIR,
    ensure_dirs,
    get_spark,
    read_parquet,
)

ALLOWED_STATUS = [
    "approved", "canceled", "created", "delivered",
    "invoiced", "processing", "shipped", "unavailable",
]


def _result(table, check, column, status, details, severity="critical"):
    return {
        "table": table,
        "check": check,
        "column": column,
        "status": status,
        "severity": severity,
        "details": details,
    }


def check_not_null(df, table, columns, severity="critical"):
    out = []
    for col in columns:
        nulls = df.filter(F.col(col).isNull()).count()
        out.append(_result(
            table, f"not_null[{col}]", col,
            "PASS" if nulls == 0 else "FAIL",
            {"nulls": nulls}, severity,
        ))
    return out


def check_unique(df, table, keys, severity="critical"):
    total = df.count()
    distinct = df.select(*keys).distinct().count()
    duplicates = total - distinct
    return [_result(
        table, f"unique[{','.join(keys)}]", ",".join(keys),
        "PASS" if duplicates == 0 else "FAIL",
        {"rows": total, "distinct": distinct, "duplicates": duplicates},
        severity,
    )]


def check_referential(child, child_col, parent, parent_col, table, severity="warning"):
    parent_keys = parent.select(F.col(parent_col).alias(child_col)).distinct()
    missing = (
        child.select(child_col).distinct()
        .join(parent_keys, on=child_col, how="left_anti")
        .count()
    )
    return [_result(
        table, f"fk[{child_col}->{parent_col}]", child_col,
        "PASS" if missing == 0 else "FAIL",
        {"missing_refs": missing}, severity,
    )]


def check_range(df, table, column, minimum, maximum, severity="warning"):
    invalid = df.filter(
        F.col(column).isNotNull()
        & ((F.col(column) < minimum) | (F.col(column) > maximum))
    ).count()
    return [_result(
        table, f"range[{minimum},{maximum}]", column,
        "PASS" if invalid == 0 else "FAIL",
        {"out_of_range": invalid}, severity,
    )]


def check_accepted_values(df, table, column, allowed, severity="critical"):
    invalid = df.filter(
        F.col(column).isNotNull() & ~F.col(column).isin(*allowed)
    ).count()
    return [_result(
        table, "accepted_values", column,
        "PASS" if invalid == 0 else "FAIL",
        {"invalid": invalid, "allowed": allowed}, severity,
    )]


def check_min_rows(df, table, minimum, severity="critical"):
    rows = df.count()
    return [_result(
        table, f"min_rows[{minimum}]", None,
        "PASS" if rows >= minimum else "FAIL",
        {"rows": rows}, severity,
    )]


def check_freshness(df, table, column, threshold_iso, severity="warning"):
    max_value = df.agg(F.max(F.col(column))).first()[0]
    ok = max_value is not None and str(max_value) >= threshold_iso
    return [_result(
        table, f"freshness>={threshold_iso}", column,
        "PASS" if ok else "FAIL",
        {"max_value": str(max_value)}, severity,
    )]


def run_checks(spark):
    results = []

    customers = read_parquet(spark, SILVER_DIR / "customers")
    orders = read_parquet(spark, SILVER_DIR / "orders")
    items = read_parquet(spark, SILVER_DIR / "order_items")
    payments = read_parquet(spark, SILVER_DIR / "order_payments")
    reviews = read_parquet(spark, SILVER_DIR / "order_reviews")
    products = read_parquet(spark, SILVER_DIR / "products")
    sellers = read_parquet(spark, SILVER_DIR / "sellers")
    geo = read_parquet(spark, SILVER_DIR / "geolocation")

    # ── Silver : clés et volumes ──────────────────────────────
    results += check_not_null(customers, "silver.customers", ["customer_id", "customer_unique_id"])
    results += check_unique(customers, "silver.customers", ["customer_id"])
    results += check_min_rows(customers, "silver.customers", 90_000)

    results += check_not_null(orders, "silver.orders", ["order_id", "customer_id", "order_purchase_timestamp"])
    results += check_unique(orders, "silver.orders", ["order_id"])
    results += check_accepted_values(orders, "silver.orders", "order_status", ALLOWED_STATUS)
    results += check_min_rows(orders, "silver.orders", 90_000)

    results += check_not_null(items, "silver.order_items", ["order_id", "product_id", "seller_id", "price"])
    results += check_unique(items, "silver.order_items", ["order_id", "order_item_id"])
    results += check_range(items, "silver.order_items", "price", 0, 100_000)
    results += check_min_rows(items, "silver.order_items", 100_000)

    results += check_not_null(payments, "silver.order_payments", ["order_id", "payment_value"])
    results += check_unique(payments, "silver.order_payments", ["order_id", "payment_sequential"])
    results += check_range(payments, "silver.order_payments", "payment_value", 0, 1_000_000)

    results += check_not_null(reviews, "silver.order_reviews", ["review_id", "order_id", "review_score"])
    results += check_unique(reviews, "silver.order_reviews", ["review_id"])
    results += check_range(reviews, "silver.order_reviews", "review_score", 1, 5)

    results += check_not_null(products, "silver.products", ["product_id"])
    results += check_unique(products, "silver.products", ["product_id"])
    results += check_not_null(sellers, "silver.sellers", ["seller_id"])
    results += check_unique(sellers, "silver.sellers", ["seller_id"])
    results += check_range(geo, "silver.geolocation", "lat", -33.75, 5.27)
    results += check_range(geo, "silver.geolocation", "lng", -73.99, -34.79)

    # ── Intégrité référentielle ───────────────────────────────
    results += check_referential(items, "order_id", orders, "order_id", "silver.order_items")
    results += check_referential(items, "product_id", products, "product_id", "silver.order_items")
    results += check_referential(items, "seller_id", sellers, "seller_id", "silver.order_items")
    results += check_referential(payments, "order_id", orders, "order_id", "silver.order_payments")
    results += check_referential(reviews, "order_id", orders, "order_id", "silver.order_reviews")
    results += check_referential(orders, "customer_id", customers, "customer_id", "silver.orders")

    # ── Gold ──────────────────────────────────────────────────
    dim_customers = read_parquet(spark, GOLD_DIR / "dim_customers")
    fact_orders = read_parquet(spark, GOLD_DIR / "fact_orders")
    fact_items = read_parquet(spark, GOLD_DIR / "fact_order_items")
    results += check_unique(dim_customers, "gold.dim_customers", ["customer_unique_id"])
    results += check_unique(fact_orders, "gold.fact_orders", ["order_id"])
    results += check_unique(fact_items, "gold.fact_order_items", ["order_id", "order_item_id"])
    results += check_freshness(fact_orders, "gold.fact_orders", "order_purchase_timestamp", "2018-01-01")

    return results


def build_report(results):
    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")
    critical = sum(
        1 for r in results
        if r["status"] == "FAIL" and r["severity"] == "critical"
    )
    warnings = sum(
        1 for r in results
        if r["status"] == "FAIL" and r["severity"] == "warning"
    )
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "total": len(results),
            "passed": passed,
            "failed": failed,
            "critical_failures": critical,
            "warnings": warnings,
        },
        "checks": results,
    }


def main() -> None:
    spark = get_spark("DataQuality")
    t0 = time.time()
    try:
        ensure_dirs()
        results = run_checks(spark)
        report = build_report(results)

        for r in results:
            label = "OK  " if r["status"] == "PASS" else "FAIL"
            print(f"[{label}] {r['table']:25s} {r['check']:45s} {r['details']}")

        (REPORTS_DIR / "quality_report.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        summary = report["summary"]
        print(
            f"\n[Résumé] {summary['passed']}/{summary['total']} OK, "
            f"{summary['warnings']} avertissement(s), "
            f"{summary['critical_failures']} échec(s) critique(s) "
            f"en {time.time()-t0:.1f}s"
        )
        if summary["critical_failures"] > 0:
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()