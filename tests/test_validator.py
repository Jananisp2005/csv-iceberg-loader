
from datetime import date

from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    StringType,
    DoubleType,
    DateType,
)

from loader.pipeline.validator import validate


def test_validate_good_and_bad_rows(spark):
    # All incoming CSV columns are strings.
    raw_data = [
        ("101", "1", "Salem", "500.0", "2025-12-20", "UPI"),
        ("ABC", "2", "Chennai", "100.0", "2025-12-20", "CARD"),
        ("103", "3", "", "100.0", "2025-12-20", "CARD"),
        ("104", "4", "Erode", "-50.0", "2025-12-20", "UPI"),
        ("105", "5", "Salem", "200.0", "2025-13-40", "UPI"),
        ("106", "6", "Salem", "200.0", "2025-12-20", ""),
    ]

    columns = [
        "order_id",
        "customer_id",
        "city",
        "amount",
        "order_date",
        "payment_method",
    ]

    raw_df = spark.createDataFrame(raw_data, columns)

    # Expected schema from our Avro-to-Spark conversion.
    spark_schema = StructType([
        StructField("order_id", LongType(), nullable=False),
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("order_date", DateType(), nullable=False),
        StructField("payment_method", StringType(), nullable=True),
    ])

    good_df, bad_df = validate(raw_df, spark_schema)

    # Check record counts.
    assert good_df.count() == 2
    assert bad_df.count() == 4

    # Check successfully converted data types.
    assert isinstance(good_df.schema["order_id"].dataType, LongType)
    assert isinstance(good_df.schema["amount"].dataType, DoubleType)
    assert isinstance(good_df.schema["order_date"].dataType, DateType)

    # Check good rows.
    good_rows = good_df.collect()

    valid_order = next(
        row for row in good_rows if row["order_id"] == 101
    )

    assert valid_order["order_date"] == date(2025, 12, 20)

    # Optional empty payment_method should remain valid.
    optional_row = next(
        row for row in good_rows if row["order_id"] == 106
    )

    assert optional_row["payment_method"] is None

    # Check rejection reasons.
    bad_rows = bad_df.collect()

    reasons = {
        row["order_id"]: row["reject_reason"]
        for row in bad_rows
    }

    assert "order_id: not a valid long" in reasons["ABC"]
    assert "city: required value is empty" in reasons["103"]
    assert "amount: must be > 0" in reasons["104"]
    assert "order_date: not a valid date" in reasons["105"]

    # Check original invalid values are preserved.
    invalid_order = next(
        row for row in bad_rows if row["order_id"] == "ABC"
    )

    assert invalid_order["order_id"] == "ABC"

    invalid_date = next(
        row for row in bad_rows if row["order_id"] == "105"
    )

    assert invalid_date["order_date"] == "2025-13-40"

