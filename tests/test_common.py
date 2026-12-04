from pipelines import common


def test_tables_mapping():
    assert len(common.TABLES) == 9
    assert common.TABLES["orders"] == "olist_orders_dataset"
    assert common.TABLES["product_category_translation"] == "product_category_name_translation"


def test_path_helpers():
    assert common.bronze_path("orders").name == "olist_orders_dataset"
    assert common.silver_path("orders").name == "orders"
    assert common.gold_path("fact_orders").name == "fact_orders"