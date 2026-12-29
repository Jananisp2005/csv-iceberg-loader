
import asyncio
from unittest.mock import MagicMock, patch
from unittest.mock import AsyncMock

from loader.pipeline.runner import run_pipeline
from loader.exceptions import PipelineNotFound

from types import SimpleNamespace



class FakeRegistryClient:
    async def get_pipeline(self, name):
        raise PipelineNotFound(
            f"Pipeline '{name}' not found"
        )


def test_pipeline_not_found():
    fake_spark = MagicMock()

    with patch(
        "loader.pipeline.runner.create_spark_session",
        return_value=fake_spark,
    ), patch(
        "loader.pipeline.runner.record_run"
    ) as mock_record_run:

        status = asyncio.run(
            run_pipeline(
                pipeline_name="missing-pipeline",
                source_path="s3a://raw-zone/orders/missing.csv",
                registry_client=FakeRegistryClient(),
            )
        )

    assert status == "FAILED"
    mock_record_run.assert_called_once()
    fake_spark.stop.assert_called_once()


class FakeRegistrySuccess:
    async def get_pipeline(self, name):
        return SimpleNamespace(
            name=name,
            group_id="shopkart",
            artifact_id="shopkart-order",
            target_table="orders_loaded",
            status="active",
        )


class FakeApicurioFailure:
    async def get_schema(self, group_id, artifact_id):
        raise Exception("Schema retrieval failed")


def test_schema_failure():
    fake_spark = MagicMock()

    with patch(
        "loader.pipeline.runner.create_spark_session",
        return_value=fake_spark,
    ), patch(
        "loader.pipeline.runner.record_run"
    ) as mock_record_run:

        status = asyncio.run(
            run_pipeline(
                pipeline_name="shopkart-orders",
                source_path="s3a://raw-zone/orders/test.csv",
                registry_client=FakeRegistrySuccess(),
                apicurio_client=FakeApicurioFailure(),
            )
        )

    assert status == "FAILED"
    mock_record_run.assert_called_once()
    fake_spark.stop.assert_called_once()


def test_already_loaded_file():
    fake_spark = MagicMock()

    with patch(
        "loader.pipeline.runner.create_spark_session",
        return_value=fake_spark,
    ), patch(
        "loader.pipeline.runner.create_table_if_not_exists"
    ), patch(
        "loader.pipeline.runner.avro_to_spark",
         return_value=MagicMock(),
    ), patch(
        "loader.pipeline.runner.is_file_already_loaded",
        return_value=True,
    ), patch(
        "loader.pipeline.runner.record_run"
    ) as mock_record_run:

        status = asyncio.run(
            run_pipeline(
                pipeline_name="shopkart-orders",
                source_path="s3a://raw-zone/orders/test.csv",
                registry_client=FakeRegistrySuccess(),
                apicurio_client=SimpleNamespace(
                     get_schema=AsyncMock(return_value={})
                ),
            )
        )

    assert status == "SKIPPED"
    mock_record_run.assert_called_once()
