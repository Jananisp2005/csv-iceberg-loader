import httpx
from pydantic import BaseModel


from loader.exceptions import (
    PipelineNotFound,
    SchemaNotFound,
    RegistryUnavailable,
)

class PipelineConfig(BaseModel):
    id: int
    name: str
    group_id: str
    artifact_id: str
    schema_version: str
    target_table: str
    status: str


class RegistryClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    async def get_pipeline(self, name: str) -> PipelineConfig:
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    f"{self.base_url}/pipelines",
                    params={"search": name},
                )

            if response.status_code == 503:
                raise RegistryUnavailable("Pipeline Registry unavailable")

            response.raise_for_status()
            data = response.json()

            for item in data["items"]:
                if item["name"] == name:
                    if item["status"] != "active":
                        raise PipelineNotFound(
                            f"Pipeline '{name}' is inactive"
                        )
                    return PipelineConfig(**item)

            raise PipelineNotFound(f"Pipeline '{name}' not found")

        except httpx.HTTPError as exc:
            raise RegistryUnavailable(
                "Could not connect to Pipeline Registry"
            ) from exc
