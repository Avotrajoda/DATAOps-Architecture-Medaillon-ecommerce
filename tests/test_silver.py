import pytest

from pipelines.common import SILVER_DIR

pytestmark = pytest.mark.skipif(
    not SILVER_DIR.exists(), reason="Silver non généré"
)

EXPECTED = {
    "customers": 99_441,
    "geolocation": 19_010,
    "sellers": 3_095,
    "products": 32_951,
    "product_category_translation": 71,
    "orders": 99_441,
    "order_items": 112_650,
    "order_payments": 103_886,
    "order_reviews": 98_410,
}


def test_silver_row_counts(spark):
    for table, expected in EXPECTED.items():
        df = spark.read.parquet(str(SILVER_DIR / table))
        assert df.count() == expected, f"{table} : {df.count()} != {expected}"


def test_silver_orders_enriched(spark):
    df = spark.read.parquet(str(SILVER_DIR / "orders"))
    assert {"delivery_days", "delay_days", "customer_unique_id"} <= set(df.columns)


def test_silver_reviews_unique(spark):
    df = spark.read.parquet(str(SILVER_DIR / "order_reviews"))
    assert df.count() == df.select("review_id").distinct().count()