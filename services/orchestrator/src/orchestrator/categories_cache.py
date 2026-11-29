"""category_name → categoryIds resolution with an in-memory TTL cache."""

from __future__ import annotations

import time
from typing import Any

from shared.logging import get_logger

from orchestrator.flexbe_client import FlexbeGateway, MockFlexbeClient

log = get_logger(__name__)


class CategoriesCache:
    def __init__(self, client: FlexbeGateway, *, ttl_seconds: int = 3600) -> None:
        self._client = client
        self._ttl = ttl_seconds
        self._cache: dict[int, tuple[float, dict[str, int]]] = {}

    async def _mapping(self, site_id: int) -> dict[str, int]:
        now = time.monotonic()
        cached = self._cache.get(site_id)
        if cached is not None and now - cached[0] < self._ttl:
            return cached[1]
        mapping = await self._client.list_categories(site_id)
        self._cache[site_id] = (now, mapping)
        log.info(
            "flexbe.categories_loaded",
            site_id=site_id,
            count=len(mapping),
        )
        return mapping

    async def resolve(self, site_id: int, name: str | None) -> int | None:
        if not name:
            return None
        if isinstance(self._client, MockFlexbeClient):
            return self._client.category_id(site_id, name)
        return (await self._mapping(site_id)).get(name.strip().casefold())

    def invalidate(self, site_id: int | None = None) -> None:
        if site_id is None:
            self._cache.clear()
        else:
            self._cache.pop(site_id, None)


def category_names(mapping: dict[str, Any]) -> list[str]:
    return sorted(mapping)
