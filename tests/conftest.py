
import pytest

from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    Create one local Spark session for the test session.
    No Polaris or external services required.
    """
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("CSV-Iceberg-Loader-Tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()

