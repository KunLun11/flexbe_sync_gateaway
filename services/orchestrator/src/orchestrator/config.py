"""Orchestrator settings (SPEC §8, §11)."""

from __future__ import annotations

from pydantic import Field, SecretStr
from shared.config import BaseServiceSettings


class OrchestratorSettings(BaseServiceSettings):
    service_name: str = "orchestrator"
    kafka_consumer_group: str = "orchestrator-worker"

    flexbe_api_base_url: str = "https://api.flexbe.com"
    flexbe_api_key: SecretStr = SecretStr("")
    flexbe_default_site_id: int = 0
    flexbe_concurrency: int = Field(default=3, ge=1, le=10)
    flexbe_max_attempts: int = Field(default=3, ge=1, le=10)
    flexbe_price_multiplier: float = 1.0
    flexbe_batch_path: str = "/sites/{site_id}/ecommerce/products/batch"
    flexbe_categories_path: str = "/sites/{site_id}/ecommerce/categories"
    flexbe_request_timeout_seconds: float = 30.0
    categories_ttl_seconds: int = 3600

    # Local demo / tests: answer without calling the real API.
    flexbe_mock: bool = False

    orch_batch_size: int = Field(default=50, ge=1, le=200)
    orch_failed_threshold: float = Field(default=0.5, ge=0.0, le=1.0)
