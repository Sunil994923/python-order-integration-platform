"""Application configuration loaded from environment variables / .env file."""

from functools import lru_cache
from typing import Any

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Central settings for the local POC. No cloud or paid services required."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "python-order-integration-platform"
    app_env: str = "local"
    log_level: str = "INFO"
    api_host: str = "127.0.0.1"
    api_port: int = 8000

    database_url: str = "sqlite:///./data/orders.db"

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_orders_topic: str = "orders.created"
    kafka_dlq_topic: str = "orders.dlq"
    kafka_consumer_group: str = "order-integration-consumer"

    max_processing_attempts: int = Field(default=3, ge=1, le=10)
    retry_base_delay_seconds: float = Field(default=1.0, ge=0)

    warehouse_map: dict[str, str] = Field(
        default_factory=lambda: {
            "BAROTA": "80679",
            "HYD01": "80680",
            "BLR01": "80681",
        }
    )

    @field_validator("warehouse_map", mode="before")
    @classmethod
    def parse_warehouse_map(cls, value: Any) -> Any:
        if isinstance(value, str):
            import json

            return json.loads(value)
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
