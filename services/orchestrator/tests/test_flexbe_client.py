"""Flexbe HTTP client tests with respx (SPEC §8.4)."""

from __future__ import annotations

import httpx
import pytest
import respx
from orchestrator.config import OrchestratorSettings
from orchestrator.flexbe_client import (
    FlexbeAuthError,
    FlexbeClient,
    FlexbeServerError,
)
from pydantic import SecretStr
from tenacity import wait_none


def make_client() -> FlexbeClient:
    settings = OrchestratorSettings(
        flexbe_api_base_url="https://api.test",
        flexbe_api_key=SecretStr("secret"),
        flexbe_max_attempts=3,
        flexbe_request_timeout_seconds=5,
        service_name="orchestrator",
    )
    return FlexbeClient(settings)


BATCH_URL = "https://api.test/sites/1/ecommerce/products/batch"


@pytest.fixture(autouse=True)
def no_backoff() -> None:
    FlexbeClient._request.retry.wait = wait_none()  # type: ignore[attr-defined]


@respx.mock
async def test_upsert_batch_parses_response() -> None:
    respx.post(BATCH_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "created": [{"index": 0, "id": 11}],
                "updated": [{"index": 1, "id": 22}],
                "errors": [],
            },
        )
    )
    client = make_client()
    try:
        result = await client.upsert_batch(1, [{"name": "A"}, {"name": "B"}])
    finally:
        await client.aclose()

    assert result.created == {0: 11}
    assert result.updated == {1: 22}


@respx.mock
async def test_auth_error_is_not_retried() -> None:
    route = respx.post(BATCH_URL).mock(return_value=httpx.Response(401))
    client = make_client()
    try:
        with pytest.raises(FlexbeAuthError):
            await client.upsert_batch(1, [{"name": "A"}])
    finally:
        await client.aclose()

    assert route.call_count == 1


@respx.mock
async def test_server_error_is_retried_three_times() -> None:
    route = respx.post(BATCH_URL).mock(return_value=httpx.Response(503))
    client = make_client()
    try:
        with pytest.raises(FlexbeServerError):
            await client.upsert_batch(1, [{"name": "A"}])
    finally:
        await client.aclose()

    assert route.call_count == 3


@respx.mock
async def test_rate_limit_waits_and_retries() -> None:
    route = respx.post(BATCH_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json={"created": [{"index": 0, "id": 5}]}),
        ]
    )
    client = make_client()
    try:
        result = await client.upsert_batch(1, [{"name": "A"}])
    finally:
        await client.aclose()

    assert result.created == {0: 5}
    assert route.call_count == 2


@respx.mock
async def test_list_categories_normalizes_names() -> None:
    respx.get("https://api.test/sites/1/ecommerce/categories").mock(
        return_value=httpx.Response(
            200,
            json={"list": [{"id": 7, "name": " Одежда "}, {"id": 8, "name": "Обувь"}]},
        )
    )
    client = make_client()
    try:
        mapping = await client.list_categories(1)
    finally:
        await client.aclose()

    assert mapping == {"одежда": 7, "обувь": 8}
