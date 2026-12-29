from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    DoubleType,
    FloatType,
    StringType,
    BooleanType,
    DateType,
)

from loader.exceptions import UnsupportedSchemaType


AVRO_TO_SPARK = {
    "long": LongType,
    "int": IntegerType,
    "double": DoubleType,
    "float": FloatType,
    "string": StringType,
    "boolean": BooleanType,
}


def convert_field_type(avro_type, field_name):
    nullable = False

    # Optional field: ["null", X]
    if isinstance(avro_type, list):
        if len(avro_type) != 2 or "null" not in avro_type:
            raise UnsupportedSchemaType(
                f"Unsupported Avro type for field '{field_name}'"
            )

        avro_type = next(item for item in avro_type if item != "null")
        nullable = True

    # Date logical type
    if isinstance(avro_type, dict):
        if (
            avro_type.get("type") == "int"
            and avro_type.get("logicalType") == "date"
        ):
            return DateType(), nullable

        raise UnsupportedSchemaType(
            f"Unsupported Avro type for field '{field_name}'"
        )

    # Normal Avro types
    if not isinstance(avro_type, str):
     raise UnsupportedSchemaType(
        f"Unsupported Avro type for field '{field_name}'"
    )
    
    spark_type = AVRO_TO_SPARK.get(avro_type)

    if spark_type is None:
        raise UnsupportedSchemaType(
            f"Unsupported Avro type for field '{field_name}'"
        )

    return spark_type(), nullable


def avro_to_spark(avro_schema: dict) -> StructType:
    fields = []

    for field in avro_schema["fields"]:
        field_name = field["name"]

        spark_type, nullable = convert_field_type(
            field["type"],
            field_name,
        )

        fields.append(
            StructField(
                field_name,
                spark_type,
                nullable=nullable,
            )
        )

    return StructType(fields)
