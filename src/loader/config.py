from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    raw_s3_endpoint: str
    raw_s3_access_key: str
    raw_s3_secret_key: str
    raw_bucket: str
    pipeline_registry_url: str = "http://localhost:8000"
    apicurio_url: str = "http://localhost:8081/apis/registry/v3"
    polaris_uri: str
    polaris_warehouse: str
    etl_client_id: str
    etl_client_secret: str
    
def get_settings() -> Settings:
    return Settings()
