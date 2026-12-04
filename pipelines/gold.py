"""Couche Gold : modèle en étoile + features ML."""

from __future__ import annotations

import time

from pyspark.sql import functions as F

from pipelines.common import (
    GOLD_DIR,
    ensure_dirs,
    get_spark,
    read_parquet,
    silver_path,
    write_parquet,
)


def _silver(spark, table):
    return read_parquet(spark, silver_path(table))


def build_gold(spark) -> dict[str, int]:
    ensure_dirs()
    counts: dict[str, int] = {}

    customers = _silver(spark, "customers")
    products = _silver(spark, "products")
    sellers = _silver(spark, "sellers")
    orders = _silver(spark, "orders")
    items = _silver(spark, "order_items")
    payments = _silver(spark, "order_payments")
    reviews = _silver(spark, "order_reviews")

    # ═══════════════════════════════════════════════════════════
    #  DIMENSIONS
    # ═══════════════════════════════════════════════════════════

    # dim_customers : une seule ligne par client
    dim_customers = customers.select(
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "customer_zip_code_prefix",
    ).dropDuplicates(["customer_unique_id"])
    counts["dim_customers"] = write_parquet(dim_customers, GOLD_DIR / "dim_customers")
    print(f"[Gold] dim_customers   {counts['dim_customers']:>8,d}")

    # dim_products
    dim_products = products.select(
        "product_id",
        F.coalesce(
            "product_category_name_english",
            "product_category_name",
            F.lit("unknown"),
        ).alias("category"),
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ).dropDuplicates(["product_id"])
    counts["dim_products"] = write_parquet(dim_products, GOLD_DIR / "dim_products")
    print(f"[Gold] dim_products    {counts['dim_products']:>8,d}")

    # dim_sellers
    dim_sellers = sellers.select(
        "seller_id", "seller_city", "seller_state"
    ).dropDuplicates(["seller_id"])
    counts["dim_sellers"] = write_parquet(dim_sellers, GOLD_DIR / "dim_sellers")
    print(f"[Gold] dim_sellers     {counts['dim_sellers']:>8,d}")

    # dim_dates : calendrier 2016-01-01 → 2019-12-31 inclus
    n_days = int(
        spark.sql("SELECT datediff('2019-12-31', '2016-01-01') AS d").first()[0]
    ) + 1
    dim_dates = spark.range(n_days).select(
        F.date_add(
            F.lit("2016-01-01").cast("date"),
            F.col("id").cast("int"),
        ).alias("full_date")
    ).select(
        "full_date",
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.dayofmonth("full_date").alias("day"),
        F.quarter("full_date").alias("quarter"),
        F.dayofweek("full_date").alias("day_of_week"),
    )
    counts["dim_dates"] = write_parquet(dim_dates, GOLD_DIR / "dim_dates")
    print(f"[Gold] dim_dates       {counts['dim_dates']:>8,d}")

    # ═══════════════════════════════════════════════════════════
    #  FAITS
    # ═══════════════════════════════════════════════════════════

    fact_orders = orders.select(
        "order_id",
        "customer_id",
        "customer_unique_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "delivery_days",
        "delay_days",
    )
    counts["fact_orders"] = write_parquet(fact_orders, GOLD_DIR / "fact_orders")
    print(f"[Gold] fact_orders     {counts['fact_orders']:>8,d}")

    fact_order_items = items.select(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value",
    )
    counts["fact_order_items"] = write_parquet(
        fact_order_items, GOLD_DIR / "fact_order_items"
    )
    print(f"[Gold] fact_items      {counts['fact_order_items']:>8,d}")

    fact_payments = payments.select(
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    )
    counts["fact_payments"] = write_parquet(
        fact_payments, GOLD_DIR / "fact_payments"
    )
    print(f"[Gold] fact_payments   {counts['fact_payments']:>8,d}")

    fact_reviews = reviews.select(
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    )
    counts["fact_reviews"] = write_parquet(
        fact_reviews, GOLD_DIR / "fact_reviews"
    )
    print(f"[Gold] fact_reviews    {counts['fact_reviews']:>8,d}")

    # ═══════════════════════════════════════════════════════════
    #  FEATURES ML PAR CLIENT
    # ═══════════════════════════════════════════════════════════

    agg_orders = orders.groupBy("customer_unique_id").agg(
        F.count("*").alias("nb_orders"),
        F.avg("delivery_days").alias("avg_delivery_days"),
        F.avg(F.coalesce("delay_days", F.lit(0))).alias("avg_delay_days"),
        F.max("order_purchase_timestamp").alias("last_purchase"),
    )

    orders_customer = orders.select("order_id", "customer_unique_id")

    agg_items = (
        items.join(orders_customer, on="order_id", how="left")
        .groupBy("customer_unique_id")
        .agg(
            F.count("*").alias("nb_items"),
            F.sum(F.col("price") + F.col("freight_value")).alias("total_revenue"),
        )
    )

    agg_reviews = (
        reviews.join(orders_customer, on="order_id", how="left")
        .groupBy("customer_unique_id")
        .agg(
            F.avg("review_score").alias("avg_review_score"),
            F.count("*").alias("nb_reviews"),
        )
    )

    features = (
        agg_orders
        .join(agg_items, on="customer_unique_id", how="left")
        .join(agg_reviews, on="customer_unique_id", how="left")
    )
    counts["features_customer_orders"] = write_parquet(
        features, GOLD_DIR / "features_customer_orders"
    )
    print(f"[Gold] features        {counts['features_customer_orders']:>8,d}")

    return counts


def main() -> None:
    spark = get_spark("Gold")
    t0 = time.time()
    try:
        counts = build_gold(spark)
        print(f"[Gold] total {sum(counts.values()):,d} lignes en {time.time()-t0:.1f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()