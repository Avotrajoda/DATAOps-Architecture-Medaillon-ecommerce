"""Fixtures pytest : session Spark locale et légère."""

import os
import sys

import pytest

from pipelines.common import configure_windows_hadoop

# Force Spark à utiliser l'interpréteur du venv (driver ET workers)
_VENV_PYTHON = sys.executable
os.environ["PYSPARK_PYTHON"] = _VENV_PYTHON
os.environ["PYSPARK_DRIVER_PYTHON"] = _VENV_PYTHON
os.environ.setdefault("PYSPARK_PYTHON_DRIVER_BIND_ADDRESS", "127.0.0.1")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    configure_windows_hadoop()

    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("pytest-olist")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()