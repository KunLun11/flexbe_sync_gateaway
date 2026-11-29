"""Generate matching XLSX/JSON sample feeds (SPEC stage 6.1).

Both files contain the same products and the same two bad rows:

* one row without ``vendor_code`` (rejected by the parser);
* one duplicate of ``SKU-0001`` (rejected as duplicate).

Usage::

    uv run python scripts/make_samples.py [--rows 150]
"""

from __future__ import annotations

import argparse
import json
import random
from decimal import Decimal
from pathlib import Path

from openpyxl import Workbook

ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = ROOT / "sample_data"
CATEGORIES = ("Одежда", "Обувь", "Аксессуары", "Электроника")
HEADERS = ("vendor_code", "name", "description", "price", "quantity", "category_name")


def build_rows(count: int, *, seed: int = 42) -> list[dict[str, object]]:
    rng = random.Random(seed)
    rows: list[dict[str, object]] = []
    for index in range(1, count + 1):
        rows.append(
            {
                "vendor_code": f"SKU-{index:04d}",
                "name": f"Товар {index}",
                "description": f"Описание товара {index} для демонстрации пайплайна",
                "price": (Decimal(rng.randrange(100, 50_000)) / 100).quantize(Decimal("0.01")),
                "quantity": rng.randrange(0, 200),
                "category_name": CATEGORIES[index % len(CATEGORIES)],
            }
        )

    rows.append(
        {
            "vendor_code": "",
            "name": "Строка без артикула",
            "description": "Будет отклонена: vendor_code обязателен",
            "price": Decimal("999.00"),
            "quantity": 1,
            "category_name": "Одежда",
        }
    )
    rows.append(
        {
            "vendor_code": "SKU-0001",
            "name": "Дубликат артикула",
            "description": "Будет отклонена: duplicate vendor_code",
            "price": Decimal("999.00"),
            "quantity": 1,
            "category_name": "Одежда",
        }
    )
    return rows


def write_json(rows: list[dict[str, object]], path: Path) -> None:
    payload = [
        {key: (str(value) if isinstance(value, Decimal) else value) for key, value in row.items()}
        for row in rows
    ]
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def write_xlsx(rows: list[dict[str, object]], path: Path) -> None:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "products"
    sheet.append(list(HEADERS))
    for row in rows:
        sheet.append(
            [
                row.get(header) if not isinstance(row.get(header), Decimal) else float(row[header])  # type: ignore[arg-type]
                for header in HEADERS
            ]
        )
    workbook.save(path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=150, help="number of valid rows")
    args = parser.parse_args()

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    rows = build_rows(args.rows)
    write_json(rows, OUTPUT_DIR / "products.json")
    write_xlsx(rows, OUTPUT_DIR / "products.xlsx")
    print(
        f"Готово: {OUTPUT_DIR / 'products.xlsx'} и {OUTPUT_DIR / 'products.json'} "
        f"({len(rows)} строк, из них 2 некорректные)"
    )


if __name__ == "__main__":
    main()
