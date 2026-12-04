"""Utilitaires communs : chemins, Spark, bootstrap Windows."""

from __future__ import annotations

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
REPORTS_DIR = PROJECT_ROOT / "reports"
LOGS_DIR = PROJECT_ROOT / "logs"

# nom logique -> nom du dossier écrit par bronze.py (file.stem)
TABLES = {
    "customers": "olist_customers_dataset",
    "geolocation": "olist_geolocation_dataset",
    "sellers": "olist_sellers_dataset",
    "products": "olist_products_dataset",
    "product_category_translation": "product_category_name_translation",
    "orders": "olist_orders_dataset",
    "order_items": "olist_order_items_dataset",
    "order_payments": "olist_order_payments_dataset",
    "order_reviews": "olist_order_reviews_dataset",
}


def configure_windows_hadoop() -> None:
    """Positionne HADOOP_HOME vers tools/hadoop si nécessaire."""
    if sys.platform != "win32" or os.environ.get("HADOOP_HOME"):
        return
    hadoop_home = PROJECT_ROOT / "tools" / "hadoop"
    if (hadoop_home / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = str(hadoop_home / "bin") + os.pathsep + os.environ.get("PATH", "")


def get_spark(app_name: str = "Ecommerce-DataOps"):
    configure_windows_hadoop()
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def ensure_dirs() -> None:
    for directory in (BRONZE_DIR, SILVER_DIR, GOLD_DIR, REPORTS_DIR, LOGS_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def bronze_path(table: str) -> Path:
    return BRONZE_DIR / TABLES[table]


def silver_path(table: str) -> Path:
    return SILVER_DIR / table


def gold_path(table: str) -> Path:
    return GOLD_DIR / table


def read_parquet(spark, path: Path):
    return spark.read.parquet(str(path))


def write_parquet(df, path: Path) -> int:
    df.write.mode("overwrite").parquet(str(path))
    return df.count()