import asyncio
import uuid

from loader.config import get_settings
from loader.clients.registry import RegistryClient
from loader.clients.apicurio import ApicurioClient
from loader.schema.avro_to_spark import avro_to_spark
from loader.spark.session import create_spark_session
from loader.pipeline.reader import read_csv
from loader.pipeline.validator import validate
from loader.pipeline.writer import write_safely


SOURCE_PATH = (
    "s3a://raw-zone/orders/2026-12-24/"
    "orders_2026-12-24.csv"
)


async def main():
    settings = get_settings()

    # Step 1: Get pipeline configuration
    registry = RegistryClient(settings.pipeline_registry_url)
    pipeline = await registry.get_pipeline("shopkart-orders")

    # Step 2: Get Avro schema from Apicurio
    apicurio = ApicurioClient(settings.apicurio_url)
    avro_schema = await apicurio.get_schema(
        pipeline.group_id,
        pipeline.artifact_id,
    )

    # Step 3: Convert Avro schema to Spark schema
    spark_schema = avro_to_spark(avro_schema)

    # Step 4: Create Spark session
    spark = create_spark_session()

    try:
        table_name = f"polaris.shop.{pipeline.target_table}"
        run_id = str(uuid.uuid4())

        # Step 5: Read CSV from RustFS
        raw_df = read_csv(spark, SOURCE_PATH)

        # Step 6: Validate CSV rows
        good_df, bad_df = validate(raw_df, spark_schema)

        print("Good rows:", good_df.count())
        print("Bad rows:", bad_df.count())

        # Step 7: Safely append good rows to Iceberg
        status = write_safely(
            spark,
            good_df,
            table_name,
            spark_schema,
            SOURCE_PATH,
            run_id,
        )

        print("Loader status:", status)

        # Step 8: Verify Iceberg row count
        total_rows = spark.table(table_name).count()
        print("Iceberg total rows:", total_rows)

    finally:
        spark.stop()


if __name__ == "__main__":
    asyncio.run(main())
