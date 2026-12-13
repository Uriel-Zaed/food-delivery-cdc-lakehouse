"""Where the lakehouse finds things. Defaults work from the host; containers override them."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class LakeSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="LAKE_")

    catalog_name: str = "lake"
    catalog_uri: str = "http://localhost:8181"
    warehouse: str = "s3://warehouse/"
    s3_endpoint: str = "http://localhost:9000"
    s3_access_key: str = "minio"
    s3_secret_key: str = "minio-dev-secret"
    s3_region: str = "us-east-1"
    # Spark checkpoints (offsets, commit log, state) need a Hadoop file system: s3a://
    checkpoint_root: str = "s3a://checkpoints/lakehouse"

    # Streaming
    trigger_seconds: int = 20
    max_offsets_per_trigger: int = 20_000
    watermark_minutes: int = 10
    metrics_trigger_seconds: int = 30

    @property
    def pyiceberg_properties(self) -> dict[str, str]:
        return {
            "type": "rest",
            "uri": self.catalog_uri,
            "s3.endpoint": self.s3_endpoint,
            "s3.access-key-id": self.s3_access_key,
            "s3.secret-access-key": self.s3_secret_key,
            "s3.region": self.s3_region,
            "s3.path-style-access": "true",
        }
