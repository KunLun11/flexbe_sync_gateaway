"""Parser feed format tests (xlsx/json)."""

from __future__ import annotations

import json

import pytest
from openpyxl import Workbook
from parser.formats import FormatError, get_parser


def make_xlsx(path, rows, headers=("vendor_code", "name", "price")):
    workbook = Workbook()
    sheet = workbook.active
    sheet.append(list(headers))
    for row in rows:
        sheet.append(list(row))
    workbook.save(path)


def test_xlsx_streams_rows_and_normalizes_header(tmp_path) -> None:
    path = tmp_path / "feed.xlsx"
    make_xlsx(path, [("SKU-1", "Футболка", 1500)], headers=(" Vendor_Code ", "NAME", "Price"))

    rows = list(get_parser("xlsx")(path))

    assert len(rows) == 1
    assert rows[0].row_number == 2
    assert rows[0].data == {"vendor_code": "SKU-1", "name": "Футболка", "price": 1500}


def test_xlsx_skips_empty_rows(tmp_path) -> None:
    path = tmp_path / "feed.xlsx"
    make_xlsx(path, [("SKU-1", "A", 1), (None, None, None), ("SKU-2", "B", 2)])

    rows = list(get_parser("xlsx")(path))
    assert [row.row_number for row in rows] == [2, 4]


def test_xlsx_requires_mandatory_headers(tmp_path) -> None:
    path = tmp_path / "feed.xlsx"
    make_xlsx(path, [("SKU-1", "A")], headers=("vendor_code", "title"))

    with pytest.raises(FormatError, match="name"):
        list(get_parser("xlsx")(path))


def test_json_streams_array(tmp_path) -> None:
    path = tmp_path / "feed.json"
    path.write_text(
        json.dumps(
            [
                {"vendor_code": "SKU-1", "name": "A"},
                {"vendor_code": "SKU-2", "name": "B"},
            ]
        ),
        encoding="utf-8",
    )

    rows = list(get_parser("json")(path))
    assert [row.data["vendor_code"] for row in rows] == ["SKU-1", "SKU-2"]
    assert rows[0].row_number == 1


def test_json_rejects_non_object_items(tmp_path) -> None:
    path = tmp_path / "feed.json"
    path.write_text('["not-an-object"]', encoding="utf-8")

    with pytest.raises(FormatError):
        list(get_parser("json")(path))


def test_unknown_format_is_rejected() -> None:
    with pytest.raises(FormatError):
        get_parser("csv")
