"""KPIs métier calculés sur les tables Gold."""

from __future__ import annotations

import time

from pipelines.common import (
    GOLD_DIR,
    REPORTS_DIR,
    get_spark,
    read_parquet,
)


def _read(spark, table):
    return read_parquet(spark, GOLD_DIR / table)


def build_kpis(spark) -> dict[str, int]:
    # Chargement des tables Gold et vues temporaires SQL
    tables = {
        "fact_orders": _read(spark, "fact_orders"),
        "fact_order_items": _read(spark, "fact_order_items"),
        "fact_payments": _read(spark, "fact_payments"),
        "fact_reviews": _read(spark, "fact_reviews"),
        "dim_customers": _read(spark, "dim_customers"),
        "dim_products": _read(spark, "dim_products"),
    }
    for name, df in tables.items():
        df.createOrReplaceTempView(name)

    kpis = {}

    # 1. Revenu mensuel
    kpis["kpi_revenue_monthly"] = spark.sql("""
        SELECT year(o.order_purchase_timestamp) AS year,
               month(o.order_purchase_timestamp) AS month,
               count(DISTINCT o.order_id) AS orders,
               round(sum(i.price + i.freight_value), 2) AS revenue
        FROM fact_orders o
        JOIN fact_order_items i USING (order_id)
        GROUP BY year(o.order_purchase_timestamp),
                 month(o.order_purchase_timestamp)
        ORDER BY year, month
    """)

    # 2. Top catégories
    kpis["kpi_top_categories"] = spark.sql("""
        SELECT coalesce(p.category, 'unknown') AS category,
               round(sum(i.price + i.freight_value), 2) AS revenue,
               count(*) AS items,
               count(DISTINCT i.order_id) AS orders
        FROM fact_order_items i
        JOIN dim_products p USING (product_id)
        GROUP BY 1
        ORDER BY revenue DESC
        LIMIT 10
    """)

    # 3. Livraison par état
    kpis["kpi_delivery_by_state"] = spark.sql("""
        SELECT c.customer_state AS state,
               count(*) AS delivered_orders,
               round(avg(o.delivery_days), 2) AS avg_delivery_days,
               round(avg(o.delay_days), 2) AS avg_delay_days
        FROM fact_orders o
        JOIN dim_customers c USING (customer_unique_id)
        WHERE o.order_status = 'delivered'
          AND o.delivery_days IS NOT NULL
        GROUP BY c.customer_state
        ORDER BY avg_delivery_days DESC
    """)

    # 4. Notes vs retard
    kpis["kpi_review_vs_delay"] = spark.sql("""
        SELECT CASE
                   WHEN o.delay_days IS NULL THEN 'unknown'
                   WHEN o.delay_days <= 0 THEN 'on_time_or_early'
                   WHEN o.delay_days <= 7 THEN 'late_1_7_days'
                   ELSE 'late_8_days_plus'
               END AS delay_bucket,
               count(*) AS reviews,
               round(avg(r.review_score), 2) AS avg_review_score
        FROM fact_reviews r
        JOIN fact_orders o USING (order_id)
        GROUP BY 1
        ORDER BY avg_review_score DESC
    """)

    # 5. Taux d'annulation mensuel
    kpis["kpi_cancellation_rate_monthly"] = spark.sql("""
        SELECT year(order_purchase_timestamp) AS year,
               month(order_purchase_timestamp) AS month,
               count(*) AS orders,
               sum(CASE WHEN order_status = 'canceled' THEN 1 ELSE 0 END) AS canceled,
               round(
                   100.0 * sum(CASE WHEN order_status = 'canceled' THEN 1 ELSE 0 END)
                   / count(*), 2
               ) AS cancel_rate_pct
        FROM fact_orders
        GROUP BY year(order_purchase_timestamp),
                 month(order_purchase_timestamp)
        ORDER BY year, month
    """)

    # 6. Moyens de paiement
    kpis["kpi_payment_types"] = spark.sql("""
        SELECT payment_type,
               count(*) AS payments,
               count(DISTINCT order_id) AS orders,
               round(sum(payment_value), 2) AS total_value,
               round(avg(payment_value), 2) AS avg_payment_value
        FROM fact_payments
        GROUP BY payment_type
        ORDER BY total_value DESC
    """)

    # Export CSV
    out_dir = REPORTS_DIR / "kpis"
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, df in kpis.items():
        pdf = df.toPandas()
        pdf.to_csv(out_dir / f"{name}.csv", index=False, encoding="utf-8-sig")
        counts[name] = len(pdf)
        print(f"[KPI] {name:35s} {len(pdf):>6d} lignes")

    return counts


def main() -> None:
    spark = get_spark("KPIs")
    t0 = time.time()
    try:
        counts = build_kpis(spark)
        print(f"[KPI] {len(counts)} KPIs exportés en {time.time()-t0:.1f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()