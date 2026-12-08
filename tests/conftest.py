import pytest
from pyspark.sql import SparkSession


@pytest.fixture
def spark():
    session = (
        SparkSession.builder
        .appName("TransactionETLTests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    yield session

    session.stop()