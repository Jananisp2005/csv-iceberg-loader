import asyncio

from loader.config import get_settings
from loader.clients.registry import RegistryClient
from loader.clients.apicurio import ApicurioClient


async def main():
    settings = get_settings()

    registry = RegistryClient(settings.pipeline_registry_url)
    apicurio = ApicurioClient(settings.apicurio_url)

    # Fetch pipeline configuration
    pipeline = await registry.get_pipeline("shopkart-orders")

    print("Pipeline Details:")
    print(pipeline.model_dump())

    # Fetch Avro schema
    schema = await apicurio.get_schema(
        pipeline.group_id,
        pipeline.artifact_id,
    )

    print("\nSchema Fields:")
    for field in schema["fields"]:
        print(field["name"])


if __name__ == "__main__":
    asyncio.run(main())