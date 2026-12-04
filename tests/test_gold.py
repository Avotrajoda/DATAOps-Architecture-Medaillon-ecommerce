import pytest

from pipelines.common import GOLD_DIR, REPORTS_DIR

pytestmark = pytest.mark.skipif(
    not GOLD_DIR.exists(), reason="Gold non généré"
)

EXPECTED = {
    "dim_customers": 96_096,
    "dim_products": 32_951,
    "dim_sellers": 3_095,
    "dim_dates": 1_461,
    "fact_orders": 99_441,
    "fact_order_items": 112_650,
    "fact_payments": 103_886,
    "fact_reviews": 98_410,
    "features_customer_orders": 96_096,
}

KPIS = [
    "kpi_revenue_monthly",
    "kpi_top_categories",
    "kpi_delivery_by_state",
    "kpi_review_vs_delay",
    "kpi_cancellation_rate_monthly",
    "kpi_payment_types",
]


def test_gold_row_counts(spark):
    for table, expected in EXPECTED.items():
        df = spark.read.parquet(str(GOLD_DIR / table))
        assert df.count() == expected, f"{table} : {df.count()} != {expected}"


def test_kpi_exports():
    for name in KPIS:
        path = REPORTS_DIR / "kpis" / f"{name}.csv"
        assert path.exists(), f"KPI manquant : {path}"
        assert path.stat().st_size > 0, f"KPI vide : {path}"