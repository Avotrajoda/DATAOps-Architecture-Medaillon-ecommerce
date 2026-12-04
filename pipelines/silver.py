"""Couche Silver : nettoyage, typage, dédoublonnage, quarantaine."""

from __future__ import annotations

import json
import time

from pyspark.sql import functions as F

from pipelines.common import (
    REPORTS_DIR,
    ensure_dirs,
    get_spark,
    bronze_path,
    read_parquet,
    silver_path,
    write_parquet,
)


def _read(spark, table):
    return read_parquet(spark, bronze_path(table))


def build_silver(spark) -> dict[str, int]:
    ensure_dirs()
    counts: dict[str, int] = {}
    quarantine: dict[str, int] = {}

    # ── customers ──────────────────────────────────────────────
    df = _read(spark, "customers").select(
        "customer_id", "customer_unique_id",
        "customer_zip_code_prefix", "customer_city", "customer_state",
    ).dropDuplicates(["customer_id"])
    counts["customers"] = write_parquet(df, silver_path("customers"))
    print(f"[Silver] customers                   {counts['customers']:>8,d}")

    # ── geolocation ────────────────────────────────────────────
    df = _read(spark, "geolocation").select(
        "geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
    )
    df = df.withColumn("lat", F.col("geolocation_lat").cast("float")) \
           .withColumn("lng", F.col("geolocation_lng").cast("float"))
    df = df.filter(
        F.col("lat").between(-33.75, 5.27)
        & F.col("lng").between(-73.99, -34.79)
    )
    df = df.groupBy(
        F.col("geolocation_zip_code_prefix").cast("int").alias("zip_code_prefix")
    ).agg(
        F.avg("lat").alias("lat"),
        F.avg("lng").alias("lng"),
        F.count("*").alias("point_count"),
    )
    counts["geolocation"] = write_parquet(df, silver_path("geolocation"))
    print(f"[Silver] geolocation                 {counts['geolocation']:>8,d}")

    # ── sellers ────────────────────────────────────────────────
    df = _read(spark, "sellers").select(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
    ).dropDuplicates(["seller_id"])
    counts["sellers"] = write_parquet(df, silver_path("sellers"))
    print(f"[Silver] sellers                     {counts['sellers']:>8,d}")

    # ── traduction catégories ──────────────────────────────────
    trans = _read(spark, "product_category_translation").select(
        "product_category_name", "product_category_name_english",
    ).dropDuplicates(["product_category_name"])
    counts["product_category_translation"] = write_parquet(
        trans, silver_path("product_category_translation")
    )
    print(f"[Silver] product_category_translation {counts['product_category_translation']:>8,d}")

    # ── products ───────────────────────────────────────────────
    df = _read(spark, "products").select(
        "product_id", "product_category_name",
        F.col("product_name_lenght").cast("int").alias("product_name_length"),
        F.col("product_description_lenght").cast("int").alias("product_description_length"),
        F.col("product_photos_qty").cast("int").alias("product_photos_qty"),
        F.col("product_weight_g").cast("float").alias("product_weight_g"),
        F.col("product_length_cm").cast("float").alias("product_length_cm"),
        F.col("product_height_cm").cast("float").alias("product_height_cm"),
        F.col("product_width_cm").cast("float").alias("product_width_cm"),
    ).dropDuplicates(["product_id"])
    df = df.join(trans.select(
        "product_category_name", "product_category_name_english",
    ), on="product_category_name", how="left")
    counts["products"] = write_parquet(df, silver_path("products"))
    print(f"[Silver] products                    {counts['products']:>8,d}")

    # ── orders ─────────────────────────────────────────────────
    df = _read(spark, "orders")
    date_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for col in date_cols:
        df = df.withColumn(col, F.col(col).cast("timestamp"))

    invalid = F.col("order_id").isNull() | F.col("order_purchase_timestamp").isNull()
    quarantine["orders"] = df.filter(invalid).count()
    df = df.filter(~invalid).dropDuplicates(["order_id"])

    df = df.withColumn(
        "delivery_days",
        F.datediff(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp")),
    ).withColumn(
        "delay_days",
        F.datediff(F.col("order_delivered_customer_date"), F.col("order_estimated_delivery_date")),
    )

    customers = read_parquet(spark, silver_path("customers")).select(
        "customer_id", "customer_unique_id"
    )
    df = df.join(customers, on="customer_id", how="left")
    counts["orders"] = write_parquet(df, silver_path("orders"))
    print(f"[Silver] orders                      {counts['orders']:>8,d}")

    # ── order_items ────────────────────────────────────────────
    df = _read(spark, "order_items").select(
        "order_id",
        F.col("order_item_id").cast("int").alias("order_item_id"),
        "product_id", "seller_id",
        F.col("shipping_limit_date").cast("timestamp").alias("shipping_limit_date"),
        F.col("price").cast("float").alias("price"),
        F.col("freight_value").cast("float").alias("freight_value"),
    )
    invalid = (
        F.col("order_id").isNull()
        | F.col("product_id").isNull()
        | F.col("price").isNull()
    )
    quarantine["order_items"] = df.filter(invalid).count()
    df = df.filter(~invalid).dropDuplicates(["order_id", "order_item_id"])
    counts["order_items"] = write_parquet(df, silver_path("order_items"))
    print(f"[Silver] order_items                 {counts['order_items']:>8,d}")

    # ── order_payments ─────────────────────────────────────────
    df = _read(spark, "order_payments").select(
        "order_id",
        F.col("payment_sequential").cast("int").alias("payment_sequential"),
        "payment_type",
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("float").alias("payment_value"),
    )
    invalid = F.col("order_id").isNull() | F.col("payment_value").isNull()
    quarantine["order_payments"] = df.filter(invalid).count()
    df = df.filter(~invalid).dropDuplicates(["order_id", "payment_sequential"])
    counts["order_payments"] = write_parquet(df, silver_path("order_payments"))
    print(f"[Silver] order_payments              {counts['order_payments']:>8,d}")

    # ── order_reviews ──────────────────────────────────────────
    df = _read(spark, "order_reviews").select(
        "review_id", "order_id",
        F.col("review_score").cast("int").alias("review_score"),
        "review_comment_title", "review_comment_message",
        F.col("review_creation_date").cast("timestamp").alias("review_creation_date"),
        F.col("review_answer_timestamp").cast("timestamp").alias("review_answer_timestamp"),
    ).dropDuplicates(["review_id"])
    counts["order_reviews"] = write_parquet(df, silver_path("order_reviews"))
    print(f"[Silver] order_reviews               {counts['order_reviews']:>8,d}")

    (REPORTS_DIR / "silver_quarantine.json").write_text(
        json.dumps(quarantine, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    print(f"[Silver] quarantaine : {quarantine}")
    return counts


def main() -> None:
    spark = get_spark("Silver")
    t0 = time.time()
    try:
        counts = build_silver(spark)
        print(f"[Silver] total {sum(counts.values()):,d} lignes en {time.time()-t0:.1f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()