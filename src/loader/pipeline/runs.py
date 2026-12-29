from pyspark.sql import SparkSession

def create_runs_table(spark: SparkSession):
    """
    Create the Iceberg table used to track loader executions.
    """

    spark.sql("""
        CREATE TABLE IF NOT EXISTS polaris.shop.load_runs (
            run_id STRING,
            pipeline STRING,
            source_file STRING,
            rows_read BIGINT,
            rows_loaded BIGINT,
            rows_rejected BIGINT,
            snapshot_id BIGINT,
            status STRING,
            error STRING,
            started_at TIMESTAMP,
            finished_at TIMESTAMP
        )
        USING iceberg
    """)


def record_run(spark: SparkSession, run_record: dict):
    """
    Append one loader execution record to the Iceberg table.
    """

    create_runs_table(spark)

    schema = """
        run_id STRING,
        pipeline STRING,
        source_file STRING,
        rows_read BIGINT,
        rows_loaded BIGINT,
        rows_rejected BIGINT,
        snapshot_id BIGINT,
        status STRING,
        error STRING,
        started_at TIMESTAMP,
        finished_at TIMESTAMP
    """

    run_df = spark.createDataFrame([run_record], schema=schema)

    run_df.writeTo("polaris.shop.load_runs").append()
