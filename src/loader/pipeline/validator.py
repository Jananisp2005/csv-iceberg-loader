
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def shopkart_business_rules(casted_df: DataFrame) -> list:
    """
    ShopKart-specific business validation rules.

    Keep business rules separate from generic schema validation.
    """
    if "__cast_amount" not in casted_df.columns:
        return []

    amount = F.col("__cast_amount")

    return [
        (
            amount.isNotNull() & (amount <= 0),
            "amount: must be > 0",
        )
    ]


def validate(
    raw_df: DataFrame,
    spark_schema,
) -> tuple[DataFrame, DataFrame]:

    casted_df = raw_df
    validation_checks = []
    converted_columns = []

    # Step 1: Convert each column using the supplied Spark schema.
    for field in spark_schema.fields:
        field_name = field.name
        spark_type = field.dataType.simpleString()

        raw_column = F.col(f"`{field_name}`")
        cast_column_name = f"__cast_{field_name}"

        # Escape column names for SQL expressions.
        escaped_name = field_name.replace("`", "``")

        is_empty = (
           raw_column.isNull()
           | (F.trim(raw_column) == "")
        )   

        converted_column = F.when(
           is_empty,
           F.lit(None).cast(spark_type),
        ).otherwise(
           F.expr(f"try_cast(`{escaped_name}` AS {spark_type})")
        )

        casted_df = casted_df.withColumn(
            cast_column_name,
            converted_column,
        )

        converted_columns.append(
            F.col(cast_column_name).alias(field_name)
        )

        # Step 2: Check whether the original value is empty.
        is_empty = (
            raw_column.isNull()
            | (F.trim(raw_column) == "")
        )

        # Required fields cannot be empty.
        if not field.nullable:
            validation_checks.append(
                (
                    is_empty,
                    f"{field_name}: required value is empty",
                )
            )

        # Step 3: Check whether a present value failed conversion.
        invalid_cast = (
            (~is_empty)
            & F.col(cast_column_name).isNull()
        )

        type_labels = {
            "bigint": "long",
            "int": "int",
            "double": "double",
            "float": "float",
            "string": "string",
            "boolean": "boolean",
            "date": "date",
        }

        type_label = type_labels.get(spark_type, spark_type)

        validation_checks.append(
            (
                invalid_cast,
                f"{field_name}: not a valid {type_label}",
            )
        )

    # Step 4: Apply ShopKart-specific business rules.
    validation_checks.extend(
        shopkart_business_rules(casted_df)
    )

    # Step 5: Build rejection reasons.
    reason_columns = [
        F.when(condition, F.lit(reason))
        for condition, reason in validation_checks
    ]

    if reason_columns:
        reject_reason = F.concat_ws(
            "; ",
            F.array(*reason_columns),
        )
    else:
        reject_reason = F.lit("")

    result_df = casted_df.withColumn(
        "reject_reason",
        reject_reason,
    )

    # Step 6: Separate good and bad rows.
    good_df = (
        result_df
        .filter(F.col("reject_reason") == "")
        .select(*converted_columns)
    )

    # Bad rows retain their original text values.
    bad_df = (
        result_df
        .filter(F.col("reject_reason") != "")
        .select(
            *[F.col(f"`{field.name}`") for field in spark_schema.fields],
            F.col("reject_reason"),
        )
    )

    return good_df, bad_df

