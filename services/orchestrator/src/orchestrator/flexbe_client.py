"""Flexbe Ecommerce API client (SPEC §8).

Two implementations share one protocol:

* :class:`FlexbeClient` — real ``httpx`` client with retries and a
  semaphore that caps in-flight requests;
* :class:`MockFlexbeClient` — deterministic in-memory API used for the local
  demo (``FLEXBE_MOCK=1``) and for manual end-to-end checks without a key.
"""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
from shared.logging import get_logger
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from orchestrator.config import OrchestratorSettings

log = get_logger(__name__)


# --------------------------------------------------------------------------- #
# errors
# --------------------------------------------------------------------------- #


class FlexbeError(RuntimeError):
    """Base class; ``code`` is persisted in ``staging_products.error_code``."""

    code = "flexbe_error"


class FlexbeNetworkError(FlexbeError):
    code = "network_error"


class FlexbeServerError(FlexbeError):
    code = "server_error"


class FlexbeAuthError(FlexbeError):
    code = "auth_error"


class FlexbeRateLimitError(FlexbeError):
    code = "rate_limited"

    def __init__(self, message: str, retry_after: float = 30.0) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class FlexbeValidationError(FlexbeError):
    code = "validation_error"


# --------------------------------------------------------------------------- #
# results
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class UpsertResult:
    """Parsed ``POST /batch`` response.

    Keys of ``created``/``updated`` are indexes in the submitted item list,
    values are Flexbe product ids.
    """

    created: dict[int, int] = field(default_factory=dict)
    updated: dict[int, int] = field(default_factory=dict)
    errors: dict[int, str] = field(default_factory=dict)

    @property
    def affected(self) -> dict[int, int]:
        return {**self.created, **self.updated}


def parse_upsert_response(payload: dict[str, Any], item_count: int) -> UpsertResult:
    """Tolerant parser: accepts ``{"created": [...], "updated": [...], "errors": [...]}``."""
    result = UpsertResult()

    def _collect(key: str) -> dict[int, int]:
        collected: dict[int, int] = {}
        for entry in payload.get(key) or []:
            if not isinstance(entry, dict) or "index" not in entry:
                continue
            identifier = entry.get("id")
            if identifier is None and isinstance(entry.get("product"), dict):
                identifier = entry["product"].get("id")
            if identifier is None:
                continue
            try:
                collected[int(entry["index"])] = int(identifier)
            except (TypeError, ValueError):
                continue
        return collected

    result.created = _collect("created")
    result.updated = _collect("updated")
    for entry in payload.get("errors") or []:
        if not isinstance(entry, dict) or "index" not in entry:
            continue
        try:
            index = int(entry["index"])
        except (TypeError, ValueError):
            continue
        if 0 <= index < item_count:
            result.errors[index] = str(
                entry.get("message") or entry.get("error") or "unknown error"
            )
    return result


# --------------------------------------------------------------------------- #
# protocol
# --------------------------------------------------------------------------- #


class FlexbeGateway(Protocol):
    is_mock: bool

    async def list_categories(self, site_id: int) -> dict[str, int]: ...

    async def upsert_batch(self, site_id: int, items: list[dict[str, Any]]) -> UpsertResult: ...

    async def aclose(self) -> None: ...


# --------------------------------------------------------------------------- #
# real client
# --------------------------------------------------------------------------- #


class FlexbeClient:
    is_mock = False

    def __init__(self, settings: OrchestratorSettings) -> None:
        self._settings = settings
        self._semaphore = asyncio.Semaphore(settings.flexbe_concurrency)
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        api_key = settings.flexbe_api_key.get_secret_value()
        if api_key:
            headers["x-api-key"] = api_key
        timeout = httpx.Timeout(
            connect=5.0,
            read=settings.flexbe_request_timeout_seconds,
            write=10.0,
            pool=5.0,
        )
        self._client = httpx.AsyncClient(
            base_url=settings.flexbe_api_base_url.rstrip("/"),
            headers=headers,
            timeout=timeout,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def list_categories(self, site_id: int) -> dict[str, int]:
        path = self._settings.flexbe_categories_path.format(site_id=site_id)
        payload = await self._request("GET", path)
        if isinstance(payload, dict):
            raw_items: Any = payload.get("list") or payload.get("items") or []
        else:
            raw_items = payload
        mapping: dict[str, int] = {}
        for entry in raw_items or []:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            identifier = entry.get("id")
            if isinstance(name, str) and identifier is not None:
                mapping[name.strip().casefold()] = int(identifier)
        return mapping

    async def upsert_batch(self, site_id: int, items: list[dict[str, Any]]) -> UpsertResult:
        path = self._settings.flexbe_batch_path.format(site_id=site_id)
        payload = await self._request("POST", path, json={"items": items})
        if not isinstance(payload, dict):
            raise FlexbeValidationError("Ответ Flexbe не является JSON-объектом")
        return parse_upsert_response(payload, len(items))

    @retry(
        retry=retry_if_exception_type((FlexbeNetworkError, FlexbeServerError)),
        stop=stop_after_attempt(3),
        wait=wait_exponential_jitter(initial=1, max=16),
        reraise=True,
    )
    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
    ) -> Any:
        for attempt in range(2):  # one extra pass after a 429 sleep
            async with self._semaphore:
                try:
                    response = await self._client.request(method, path, json=json)
                except httpx.RequestError as exc:
                    raise FlexbeNetworkError(f"{method} {path}: {exc}") from exc

            if response.status_code in (401, 403):
                raise FlexbeAuthError(
                    f"Flexbe ответил {response.status_code} — проверьте FLEXBE_API_KEY"
                )
            if response.status_code == 429:
                retry_after = float(response.headers.get("Retry-After", "30"))
                if attempt == 0:
                    log.warning("flexbe.rate_limited", retry_after=retry_after)
                    await asyncio.sleep(min(retry_after, 60.0))
                    continue
                raise FlexbeRateLimitError("Flexbe: rate limit", retry_after=retry_after)
            if response.status_code >= 500:
                raise FlexbeServerError(
                    f"Flexbe вернул {response.status_code}: {response.text[:300]}"
                )
            if response.status_code >= 400:
                raise FlexbeValidationError(
                    f"Flexbe вернул {response.status_code}: {response.text[:300]}"
                )
            if not response.content:
                return {}
            try:
                return response.json()
            except json.JSONDecodeError as exc:
                raise FlexbeValidationError("Flexbe вернул некорректный JSON") from exc

        raise FlexbeRateLimitError("Flexbe: rate limit")  # pragma: no cover


# --------------------------------------------------------------------------- #
# mock client
# --------------------------------------------------------------------------- #


def _stable_id(prefix: str, value: str) -> int:
    digest = hashlib.sha256(f"{prefix}:{value}".encode()).digest()
    return int.from_bytes(digest[:6], "big") % 1_000_000_000 + 1


class MockFlexbeClient:
    """Deterministic fake API for local runs.

    Product ids are derived from ``(site_id, sku)``; a second run of the same
    batch therefore produces updates instead of creating new products.
    """

    is_mock = True

    def __init__(self, _settings: OrchestratorSettings | None = None) -> None:
        self._products: dict[tuple[int, str], int] = {}

    async def aclose(self) -> None:
        return None

    async def list_categories(self, site_id: int) -> dict[str, int]:
        # Categories are created on demand by :meth:`category_id`.
        return {}

    def category_id(self, site_id: int, name: str) -> int:
        return _stable_id("category", f"{site_id}:{name.casefold()}")

    async def upsert_batch(self, site_id: int, items: list[dict[str, Any]]) -> UpsertResult:
        result = UpsertResult()
        for index, item in enumerate(items):
            variants = item.get("variants") or [{}]
            variant = variants[0] if isinstance(variants[0], dict) else {}
            sku = str(variant.get("vendorCode") or variant.get("sku") or "")
            if not sku:
                result.errors[index] = "vendorCode is required"
                continue
            key = (site_id, sku)
            existing = item.get("id") or self._products.get(key)
            if existing:
                identifier = int(existing)
                self._products[key] = identifier
                result.updated[index] = identifier
            else:
                identifier = _stable_id("product", f"{site_id}:{sku}")
                self._products[key] = identifier
                result.created[index] = identifier
        log.info(
            "flexbe.mock_upsert",
            site_id=site_id,
            created=len(result.created),
            updated=len(result.updated),
            errors=len(result.errors),
        )
        return result


def build_client(settings: OrchestratorSettings) -> FlexbeGateway:
    if settings.flexbe_mock:
        log.warning("flexbe.mock_mode", reason="FLEXBE_MOCK=1")
        return MockFlexbeClient(settings)
    return FlexbeClient(settings)


__all__ = [
    "FlexbeAuthError",
    "FlexbeClient",
    "FlexbeError",
    "FlexbeGateway",
    "FlexbeNetworkError",
    "FlexbeRateLimitError",
    "FlexbeServerError",
    "FlexbeValidationError",
    "MockFlexbeClient",
    "UpsertResult",
    "build_client",
    "parse_upsert_response",
]
