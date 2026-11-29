"""Validator tests: required fields, normalization, duplicates."""

from __future__ import annotations

import decimal

import pytest
from parser.formats.base import FormatError, RawRow
from parser.validator import validate_rows


def rows(*items: dict) -> list[RawRow]:
    return [RawRow(row_number=index, data=item) for index, item in enumerate(items, start=2)]


def test_valid_row_is_normalized() -> None:
    result = validate_rows(
        rows(
            {
                "vendor_code": "  SKU-1 ",
                "name": " Футболка ",
                "description": "  ",
                "price": "1 500,50",
                "quantity": "5",
                "category_name": " Одежда ",
            }
        ),
        max_rows=100,
    )

    assert result.total_rows == 1
    assert not result.invalid
    row = result.valid[0]
    assert row.vendor_code == "SKU-1"
    assert row.name == "Футболка"
    assert row.description is None
    assert row.price == decimal.Decimal("1500.50")
    assert row.quantity == 5
    assert row.category_name == "Одежда"
    assert row.warnings == ()


def test_required_fields_reject_row_but_keep_raw_data() -> None:
    result = validate_rows(
        rows(
            {"vendor_code": "", "name": "A"},
            {"vendor_code": "SKU-1", "name": ""},
        ),
        max_rows=100,
    )

    assert len(result.invalid) == 2
    assert result.invalid[0].error_message.startswith("invalid:")
    assert result.invalid[0].raw_data == {"vendor_code": "", "name": "A"}


def test_duplicate_vendor_code_is_invalid_but_not_lost() -> None:
    result = validate_rows(
        rows(
            {"vendor_code": "SKU-1", "name": "A"},
            {"vendor_code": "SKU-1", "name": "B"},
        ),
        max_rows=100,
    )

    assert len(result.valid) == 1
    assert len(result.invalid) == 1
    assert "duplicate vendor_code" in result.invalid[0].error_message


def test_soft_warnings_null_bad_values() -> None:
    result = validate_rows(
        rows(
            {
                "vendor_code": "SKU-1",
                "name": "A",
                "price": "12.345",
                "quantity": "-2",
                "category_name": "x" * 300,
            }
        ),
        max_rows=100,
    )

    row = result.valid[0]
    assert row.price is None
    assert row.quantity is None
    assert row.category_name is None
    assert len(row.warnings) == 3


def test_max_rows_limit() -> None:
    with pytest.raises(FormatError, match="100"):
        validate_rows(rows(*[{"vendor_code": "A", "name": "x"}] * 101), max_rows=100)
