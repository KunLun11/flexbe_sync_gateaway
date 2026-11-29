"""Orchestrator mapping / batching / mock-client tests."""

from __future__ import annotations

import decimal

from orchestrator.batcher import chunked, chunks_from_iterable
from orchestrator.flexbe_client import (
    MockFlexbeClient,
    UpsertResult,
    parse_upsert_response,
)
from orchestrator.sync import StagingRow, build_payload


def make_row(**overrides) -> StagingRow:
    base = {
        "id": 1,
        "vendor_code": "SKU-1",
        "name": "Футболка",
        "description": "Описание",
        "price": decimal.Decimal("1500.50"),
        "quantity": 10,
        "category_name": "Одежда",
        "attempt_count": 0,
        "status": "PENDING",
    }
    base.update(overrides)
    return StagingRow(**base)


def test_chunked_preserves_order_and_size() -> None:
    assert list(chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]
    assert list(chunks_from_iterable(iter(range(3)), 5)) == [[0, 1, 2]]


def test_build_payload_create_and_update() -> None:
    row = make_row()
    payload = build_payload(row, category_id=10, existing_id=None, price_multiplier=1.0)
    assert payload["name"] == "Футболка"
    assert payload["categoryIds"] == [10]
    assert payload["variants"][0]["vendorCode"] == "SKU-1"
    assert payload["variants"][0]["price"] == 1500.5
    assert "id" not in payload

    update_payload = build_payload(row, category_id=None, existing_id=999, price_multiplier=100.0)
    assert update_payload["id"] == 999
    assert "categoryIds" not in update_payload
    assert update_payload["variants"][0]["price"] == 150050.0


def test_parse_upsert_response() -> None:
    result = parse_upsert_response(
        {
            "created": [{"index": 0, "id": 101}],
            "updated": [{"index": 1, "id": 102}],
            "errors": [{"index": 2, "message": "name too long"}],
        },
        item_count=3,
    )

    assert result.created == {0: 101}
    assert result.updated == {1: 102}
    assert result.errors == {2: "name too long"}
    assert result.affected == {0: 101, 1: 102}


def test_parse_upsert_response_nested_product() -> None:
    result = parse_upsert_response(
        {
            "created": [{"index": 0, "product": {"id": 201}}],
            "updated": [{"index": 1, "product": {"id": 202}}],
            "errors": [],
        },
        item_count=2,
    )

    assert result.created == {0: 201}
    assert result.updated == {1: 202}


async def test_mock_client_is_idempotent() -> None:
    client = MockFlexbeClient()
    payload = build_payload(make_row(), category_id=None, existing_id=None, price_multiplier=1.0)

    first = await client.upsert_batch(site_id=1, items=[payload])
    second = await client.upsert_batch(site_id=1, items=[payload])

    assert first.created == {0: first.created[0]}
    assert second.updated == {0: first.created[0]}
    assert second.created == {}


def test_upsert_result_affected_merges() -> None:
    result = UpsertResult(created={0: 1}, updated={1: 2})
    assert result.affected == {0: 1, 1: 2}
