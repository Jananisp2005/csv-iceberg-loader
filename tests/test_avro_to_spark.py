import pytest

from pyspark.sql.types import (
    LongType,
    IntegerType,
    DoubleType,
    FloatType,
    StringType,
    BooleanType,
    DateType,
)

from loader.schema.avro_to_spark import avro_to_spark
from loader.exceptions import UnsupportedSchemaType

def test_all_basic_avro_types():
    schema = {
        "fields": [
            {"name": "order_id", "type": "long"},
            {"name": "customer_id", "type": "int"},
            {"name": "amount", "type": "double"},
            {"name": "rating", "type": "float"},
            {"name": "city", "type": "string"},
            {"name": "active", "type": "boolean"},
        ]
    }

    result = avro_to_spark(schema)

    assert isinstance(result["order_id"].dataType, LongType)
    assert isinstance(result["customer_id"].dataType, IntegerType)
    assert isinstance(result["amount"].dataType, DoubleType)
    assert isinstance(result["rating"].dataType, FloatType)
    assert isinstance(result["city"].dataType, StringType)
    assert isinstance(result["active"].dataType, BooleanType)


def test_date_logical_type():
    schema = {
        "fields": [
            {
                "name": "order_date",
                "type": {"type": "int", "logicalType": "date"},
            }
        ]
    }

    result = avro_to_spark(schema)

    assert isinstance(result["order_date"].dataType, DateType)
    assert result["order_date"].nullable is False


def test_optional_union_is_nullable():
    schema = {
        "fields": [
            {"name": "payment_method", "type": ["null", "string"]}
        ]
    }

    result = avro_to_spark(schema)

    assert isinstance(result["payment_method"].dataType, StringType)
    assert result["payment_method"].nullable is True


def test_required_field_is_not_nullable():
    schema = {
        "fields": [
            {"name": "order_id", "type": "long"}
        ]
    }

    result = avro_to_spark(schema)

    assert result["order_id"].nullable is False


def test_unsupported_type_raises_error_with_field_name():
    schema = {
        "fields": [
            {"name": "order_data", "type": "bytes"}
        ]
    }

    with pytest.raises(UnsupportedSchemaType, match="order_data"):
        avro_to_spark(schema)