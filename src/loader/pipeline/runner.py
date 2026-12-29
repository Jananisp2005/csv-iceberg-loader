
import asyncio
import uuid
from datetime import datetime

from loader.config import get_settings
from loader.clients.registry import RegistryClient
from loader.clients.apicurio import ApicurioClient
from loader.exceptions import PipelineNotFound
from loader.schema.avro_to_spark import avro_to_spark
from loader.spark.session import create_spark_session
from loader.pipeline.reader import read_csv
from loader.pipeline.validator import validate
from loader.pipeline.writer import (
    create_table_if_not_exists,
    is_file_already_loaded,
    append_to_iceberg,
)
from loader.pipeline.rejects import write_rejected_rows
from loader.pipeline.runs import record_run


async def run_pipeline(
    pipeline_name: str,
    source_path: str,
    registry_client=None,
    apicurio_client=None,
):
    settings = get_settings()

    run_id = (
        datetime.now().strftime("%Y-%m-%dT%H-%M-%S")
        + "_"
        + uuid.uuid4().hex[:4]
    )

    started_at = datetime.now()
    rows_read = 0
    rows_loaded = 0
    rows_rejected = 0
    snapshot_id = None
    status = "FAILED"
    error = None

    spark = create_spark_session()

    try:
        # Step 1: Get active pipeline configuration.
        if registry_client is None:
            registry_client = RegistryClient(
                settings.pipeline_registry_url
            )

        pipeline = await registry_client.get_pipeline(
            pipeline_name
        )

        # Step 2: Get Avro schema and convert to Spark schema.
        if apicurio_client is None:
            apicurio_client = ApicurioClient(
                settings.apicurio_url
            )

        avro_schema = await apicurio_client.get_schema(
            pipeline.group_id,
            pipeline.artifact_id,
        )

        spark_schema = avro_to_spark(avro_schema)

        table_name = f"polaris.shop.{pipeline.target_table}"

        # Step 3: Create table if needed and check duplicate
        # BEFORE reading the source CSV.
        create_table_if_not_exists(
            spark,
            table_name,
            spark_schema,
        )

        if is_file_already_loaded(
            spark,
            table_name,
            source_path,
        ):
            status = "SKIPPED"
            print("Source file was already loaded. Skipping.")
        else:
            # Step 4: Read and validate CSV.
            raw_df = read_csv(spark, source_path)

            good_df, bad_df = validate(
                raw_df,
                spark_schema,
            )

            rows_loaded = good_df.count()
            rows_rejected = bad_df.count()
            rows_read = rows_loaded + rows_rejected

            # Step 5: Save rejected rows.
            rejected_path = write_rejected_rows(
                bad_df,
                pipeline_name,
                run_id,
                f"s3a://{settings.raw_bucket}/rejected",
            )

            print("Rejected rows saved:", rejected_path)

            # Append good rows with snapshot properties.
            append_to_iceberg(
                good_df,
                table_name,
                source_path,
                run_id,
            )

            # Find the snapshot created by this run.
            result = spark.sql(
                f"""
                SELECT snapshot_id
                FROM {table_name}.snapshots
                WHERE summary['loader-run-id'] = '{run_id}'
                """
            )

            snapshot_id = result.first()["snapshot_id"]
            status = "SUCCESS"

    except Exception as exc:
        status = "FAILED"
        error = str(exc)
        print(f"Loader failed: {error}")

    finally:
        finished_at = datetime.now()

        try:
            record_run(
                spark,
                {
                    "run_id": run_id,
                    "pipeline": pipeline_name,
                    "source_file": source_path,
                    "rows_read": rows_read,
                    "rows_loaded": rows_loaded,
                    "rows_rejected": rows_rejected,
                    "snapshot_id": snapshot_id,
                    "status": status,
                    "error": error,
                    "started_at": started_at,
                    "finished_at": finished_at,
                },
            )
            print("Run history recorded.")

        except Exception as log_error:
            print("Could not record run history:", str(log_error))

        spark.stop()

    print()
    print("Pipeline: ", pipeline_name)
    print("File:     ", source_path)
    print(f"Rows read: {rows_read:,}")
    print(f"Loaded:    {rows_loaded:,}")
    print(f"Rejected:  {rows_rejected:,}")
    print("Snapshot: ", snapshot_id)
    print("Status:   ", status)

    return status


if __name__ == "__main__":
    asyncio.run(
        run_pipeline(
            pipeline_name="shopkart-orders",
            source_path=(
                "s3a://raw-zone/orders/2026-12-24/"
                "orders_2026-12-24.csv"
            ),
        )
    )

