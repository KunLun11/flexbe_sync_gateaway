"""End-to-end smoke test against a running stack (SPEC stage 6.2).

Usage::

    make up
    make smoke
    # или
    uv run python tests/e2e/smoke.py --base-url http://localhost:8080

Exit code 0 means: file uploaded, batch reached COMPLETED, Flexbe sync
produced products and analytics contains at least one event.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_FILE = ROOT / "sample_data" / "products.xlsx"
TERMINAL_STATUSES = {"COMPLETED", "FAILED", "PARSING_FAILED"}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--site-id", type=int, default=12345)
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--timeout", type=float, default=300.0)
    args = parser.parse_args()

    if not args.file.is_file():
        print(f"Нет файла {args.file}. Сначала: make samples", file=sys.stderr)
        return 2

    with httpx.Client(base_url=args.base_url, timeout=30.0) as client:
        try:
            health = client.get("/healthz")
            health.raise_for_status()
        except httpx.HTTPError as exc:
            print(f"API недоступен: {exc}", file=sys.stderr)
            return 2

        content_type = (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            if args.file.suffix.lower() == ".xlsx"
            else "application/json"
        )
        with args.file.open("rb") as stream:
            response = client.post(
                "/api/uploads",
                data={"site_id": str(args.site_id)},
                files={"file": (args.file.name, stream, content_type)},
            )
        if response.status_code != 202:
            print(f"Upload failed: {response.status_code} {response.text}", file=sys.stderr)
            return 1

        payload = response.json()
        batch_id = payload["batch_id"]
        print(f"Uploaded: batch {batch_id}")

        deadline = time.monotonic() + args.timeout
        batch: dict[str, object] = {}
        while time.monotonic() < deadline:
            detail = client.get(f"/api/batches/{batch_id}")
            detail.raise_for_status()
            batch = detail.json()
            if batch["status"] in TERMINAL_STATUSES:
                break
            time.sleep(1.0)

        status = batch.get("status")
        if status not in TERMINAL_STATUSES:
            print(f"Timeout: батч всё ещё в статусе {status}", file=sys.stderr)
            return 1

        created = int(batch.get("created_count") or 0)
        updated = int(batch.get("updated_count") or 0)
        failed = int(batch.get("failed_count") or 0)
        print(
            f"Batch {batch_id}: {status}, total={batch.get('total_rows')}, "
            f"valid={batch.get('valid_rows')}, invalid={batch.get('invalid_rows')}, "
            f"created={created}, updated={updated}, failed={failed}"
        )

        if status != "COMPLETED":
            print("Батч не завершился успешно", file=sys.stderr)
            return 1
        if created + updated <= 0:
            print("Ни один товар не синхронизирован", file=sys.stderr)
            return 1

        summary = client.get("/api/analytics/summary", params={"site_id": args.site_id})
        if summary.status_code == 200:
            events = summary.json().get("items", [])
            print(f"Analytics rows: {len(events)}")
            if not events:
                print("Analytics пуста (audit buffer ещё не сброшен?)", file=sys.stderr)
                return 1
        else:
            print(f"Analytics недоступна: {summary.status_code}", file=sys.stderr)
            return 1

    print(
        f"E2E OK: batch {batch_id} COMPLETED, created={created}, updated={updated}, failed={failed}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
