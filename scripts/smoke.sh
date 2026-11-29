#!/usr/bin/env bash
# Run the end-to-end smoke test against a running stack.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

ADMIN_PORT="$(grep -E '^ADMIN_PORT=' .env 2>/dev/null | cut -d= -f2 || true)"
ADMIN_PORT="${ADMIN_PORT:-8080}"

exec uv run python tests/e2e/smoke.py --base-url "http://localhost:${ADMIN_PORT}" "$@"
