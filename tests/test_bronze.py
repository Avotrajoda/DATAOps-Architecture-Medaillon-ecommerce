import pytest

from pipelines.common import BRONZE_DIR, TABLES

pytestmark = pytest.mark.skipif(
    not BRONZE_DIR.exists(), reason="Bronze non généré"
)

EXPECTED = {
    "customers": 99_441,
    "geolocation": 1_000_163,
    "sellers": 3_095,
    "products": 32_951,
    "product_category_translation": 71,
    "orders": 99_441,
    "order_items": 112_650,
    "order_payments": 103_886,
    "order_reviews": 99_224,
}


def test_bronze_row_counts(spark):
    for table, expected in EXPECTED.items():
        df = spark.read.parquet(str(BRONZE_DIR / TABLES[table]))
        assert df.count() == expected, f"{table} : {df.count()} != {expected}"


def test_bronze_metadata_columns(spark):
    df = spark.read.parquet(str(BRONZE_DIR / TABLES["orders"]))
    assert {"ingestion_timestamp", "ingestion_date", "source_file"} <= set(df.columns)