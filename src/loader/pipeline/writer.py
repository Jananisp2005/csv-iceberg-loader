def create_table_if_not_exists(spark, table_name, spark_schema):
    """
    Create an Iceberg table using the supplied Spark schema.
    Partition the table by month of order_date.
    """

    columns = []

    for field in spark_schema.fields:
        column_name = field.name.replace("`", "``")
        column_type = field.dataType.simpleString()

        nullable = "" if field.nullable else " NOT NULL"

        columns.append(
            f"`{column_name}` {column_type}{nullable}"
        )

    schema_ddl = ",\n".join(columns)

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            {schema_ddl}
        )
        USING iceberg
        PARTITIONED BY (months(order_date))
        """
    )

def is_file_already_loaded(spark, table_name, source_path):
    """
    Check Iceberg snapshots to see whether this source file
    was successfully loaded before.
    """

    result = spark.sql(
        f"""
        SELECT snapshot_id
        FROM {table_name}.snapshots
        WHERE summary['source-file'] = '{source_path}'
        """
    )

    return result.count() > 0


def append_to_iceberg(good_df, table_name, source_path, run_id):
    """
    Append validated rows to Iceberg and stamp the snapshot
    with source file and loader run ID.
    """

    (
        good_df.writeTo(table_name)
        .option("snapshot-property.source-file", source_path)
        .option("snapshot-property.loader-run-id", run_id)
        .append()
    )


def write_safely(
    spark,
    good_df,
    table_name,
    spark_schema,
    source_path,
    run_id,
):
    """
    Safely load a source file into Iceberg only once.
    Return the loader status and snapshot ID.
    """

    create_table_if_not_exists(
        spark,
        table_name,
        spark_schema,
    )

    if is_file_already_loaded(spark, table_name, source_path):
        print("SKIPPED (already loaded)")
        return "SKIPPED", None

    append_to_iceberg(
        good_df,
        table_name,
        source_path,
        run_id,
    )

    # Find the snapshot created by this loader execution.
    result = spark.sql(
        f"""
        SELECT snapshot_id
        FROM {table_name}.snapshots
        WHERE summary['loader-run-id'] = '{run_id}'
        """
    )

    snapshot_id = result.first()["snapshot_id"]

    print("SUCCESS (data appended)")
    return "SUCCESS", snapshot_id
