"""Row validation and normalization (SPEC §7.3).

Rejected rows are not dropped: they are returned as :class:`InvalidRow` and
written to ``staging_products`` with ``status=FAILED_PERMANENT`` so that an
operator can inspect ``raw_data`` and ``error_message`` in the admin.
"""

from __future__ import annotations

import datetime as dt
import decimal
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel, ConfigDict

from parser.formats.base import FormatError, RawRow

MAX_VENDOR_CODE = 128
MAX_NAME = 512
MAX_CATEGORY = 256
MAX_PRICE = decimal.Decimal("10000000000")
PRICE_QUANT = decimal.Decimal("0.01")

_CURRENCY = re.compile(r"[₽$€\s]")
_NON_NUMERIC = re.compile(r"[^0-9.\-]")


def json_safe(value: Any) -> Any:
    """Convert Excel/Python values to something ``json.dumps`` accepts."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(item) for item in value]
    return str(value)


class ProductRow(BaseModel):
    """A valid, normalized row ready for staging."""

    model_config = ConfigDict(frozen=True)

    row_number: int
    vendor_code: str
    name: str
    description: str | None = None
    price: decimal.Decimal | None = None
    quantity: int | None = None
    category_name: str | None = None
    raw_data: dict[str, Any]
    warnings: tuple[str, ...] = ()


@dataclass(slots=True)
class InvalidRow:
    """A row that was rejected; still stored for diagnostics."""

    row_number: int
    vendor_code: str
    name: str
    error_message: str
    raw_data: dict[str, Any] = field(default_factory=dict)
    description: str | None = None
    price: decimal.Decimal | None = None
    quantity: int | None = None
    category_name: str | None = None


@dataclass(slots=True)
class ValidationResult:
    valid: list[ProductRow] = field(default_factory=list)
    invalid: list[InvalidRow] = field(default_factory=list)
    total_rows: int = 0

    @property
    def warning_count(self) -> int:
        return sum(len(row.warnings) for row in self.valid)


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _parse_price(value: Any) -> tuple[decimal.Decimal | None, str | None]:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None, None
    if isinstance(value, bool):
        return None, "price: ожидалось число"

    text = _CURRENCY.sub("", str(value)).replace(",", ".")
    if not text:
        return None, "price: пустое значение"
    if _NON_NUMERIC.search(text.replace(".", "", 1)):
        return None, f"price: не число ({value!r})"

    try:
        parsed = decimal.Decimal(text)
    except decimal.InvalidOperation:
        return None, f"price: не число ({value!r})"

    if parsed < 0:
        return None, "price: отрицательное значение"
    if parsed > MAX_PRICE:
        return None, "price: больше 10^10"
    if parsed.as_tuple().exponent < -2:  # type: ignore[operator]
        return None, "price: больше двух знаков после запятой"
    return parsed.quantize(PRICE_QUANT), None


def _parse_quantity(value: Any) -> tuple[int | None, str | None]:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None, None
    if isinstance(value, bool):
        return None, "quantity: ожидалось целое число"

    text = str(value).strip().replace(" ", "")
    try:
        number = decimal.Decimal(text)
    except decimal.InvalidOperation:
        return None, f"quantity: не число ({value!r})"

    if number != number.to_integral_value():
        return None, "quantity: не целое число"
    if number < 0:
        return None, "quantity: отрицательное значение"
    return int(number), None


def _parse_category(value: Any) -> tuple[str | None, str | None]:
    text = _as_text(value)
    if not text:
        return None, None
    if len(text) > MAX_CATEGORY:
        return None, "category_name: длиннее 256 символов"
    return text, None


def _build_invalid(row: RawRow, error_message: str) -> InvalidRow:
    data = {key: json_safe(value) for key, value in row.data.items()}
    price, _ = _parse_price(data.get("price"))
    quantity, _ = _parse_quantity(data.get("quantity"))
    return InvalidRow(
        row_number=row.row_number,
        vendor_code=_as_text(data.get("vendor_code"))[:MAX_VENDOR_CODE],
        name=_as_text(data.get("name"))[:MAX_NAME],
        error_message=f"invalid: {error_message}",
        raw_data=data,
        description=_as_text(data.get("description")) or None,
        price=price,
        quantity=quantity,
        category_name=_parse_category(data.get("category_name"))[0],
    )


def validate_rows(rows: Iterable[RawRow], *, max_rows: int) -> ValidationResult:
    """Validate a stream of raw rows.

    :raises FormatError: when the file contains more than ``max_rows`` rows.
    """
    result = ValidationResult()
    seen_vendor_codes: set[str] = set()

    for row in rows:
        result.total_rows += 1
        if result.total_rows > max_rows:
            raise FormatError(f"В файле больше {max_rows} строк — батч отклонён")

        raw = {key: json_safe(value) for key, value in row.data.items()}
        vendor_code = _as_text(raw.get("vendor_code"))
        name = _as_text(raw.get("name"))

        if not vendor_code:
            result.invalid.append(_build_invalid(row, "vendor_code обязателен"))
            continue
        if len(vendor_code) > MAX_VENDOR_CODE:
            result.invalid.append(_build_invalid(row, "vendor_code длиннее 128 символов"))
            continue
        if not name:
            result.invalid.append(_build_invalid(row, "name обязателен"))
            continue
        if len(name) > MAX_NAME:
            result.invalid.append(_build_invalid(row, "name длиннее 512 символов"))
            continue
        if vendor_code in seen_vendor_codes:
            result.invalid.append(_build_invalid(row, "duplicate vendor_code"))
            continue

        seen_vendor_codes.add(vendor_code)
        warnings: list[str] = []

        price, price_warning = _parse_price(raw.get("price"))
        if price_warning:
            warnings.append(price_warning)

        quantity, quantity_warning = _parse_quantity(raw.get("quantity"))
        if quantity_warning:
            warnings.append(quantity_warning)

        category_name, category_warning = _parse_category(raw.get("category_name"))
        if category_warning:
            warnings.append(category_warning)

        result.valid.append(
            ProductRow(
                row_number=row.row_number,
                vendor_code=vendor_code,
                name=name,
                description=_as_text(raw.get("description")) or None,
                price=price,
                quantity=quantity,
                category_name=category_name,
                raw_data=raw,
                warnings=tuple(warnings),
            )
        )

    return result
