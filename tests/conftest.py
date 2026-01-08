
# a common place to define pytest fixture (setup) for tests
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StringType, DoubleType, IntegerType
)

@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("dq_tests")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture
def sample_df(spark):
    data = [
        ("u1", "p1", 10.0, 1),
        ("u2", None, 20.0, 2),
        ("u3", "oops!", None, 3),
        ("u1", "p1", 10.0, 1),  # duplicate
    ]

    schema = "user_id string, product_id string, price double, quantity int"
    return spark.createDataFrame(data, schema)

@pytest.fixture
def expected_schema():

    return {
        "user_id": StringType(),
        "product_id": StringType(),
        "price": DoubleType(),
        "quantity": IntegerType()
    }