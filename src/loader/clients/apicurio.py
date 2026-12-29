import httpx

from loader.exceptions import SchemaNotFound, RegistryUnavailable


class ApicurioClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    async def get_schema(
        self,
        group_id: str,
        artifact_id: str,
    ) -> dict:
        url = (
            f"{self.base_url}/groups/{group_id}/artifacts/"
            f"{artifact_id}/versions/branch=latest/content"
        )

        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(url)

            if response.status_code == 404:
                raise SchemaNotFound(
                    f"Schema '{artifact_id}' not found in group '{group_id}'"
                )

            response.raise_for_status()
            return response.json()

        except httpx.HTTPError as exc:
            raise RegistryUnavailable(
                "Could not connect to Apicurio Registry"
            ) from exc
