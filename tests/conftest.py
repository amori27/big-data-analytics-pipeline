import os
import sys

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

# Spark workers must run the same Python version as the driver.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def sales(spark):
    return spark.createDataFrame(
        [
            ("east", 1, 10.0),
            ("east", 2, 20.0),
            ("east", 3, 30.0),
            ("west", 1, 5.0),
            ("west", 2, None),
        ],
        "region string, day int, amount double",
    )
