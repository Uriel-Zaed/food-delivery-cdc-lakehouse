"""Where the CDC tools find things. Defaults work from the host; the tools container overrides them."""

from __future__ import annotations

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class CdcSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CDC_")

    bootstrap_servers: str = "localhost:19092"
    schema_registry_url: str = "http://localhost:18081"
    connect_url: str = "http://localhost:8083"
    topic_prefix: str = "cdc"
    connector_name: str = "postgres-app"
    connector_config: Path = Path("cdc/connectors/postgres-app.json")
    contracts_dir: Path = Path("contracts")
