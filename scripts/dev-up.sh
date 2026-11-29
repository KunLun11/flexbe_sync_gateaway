#!/usr/bin/env bash
# One-command local start: build images, boot the stack, wait for the API.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ ! -f .env ]]; then
    cp .env.example .env
    echo "Создан .env из .env.example (FLEXBE_MOCK=1 — локальная демонстрация)."
fi

ADMIN_PORT="$(grep -E '^ADMIN_PORT=' .env | cut -d= -f2 || true)"
ADMIN_PORT="${ADMIN_PORT:-8080}"

docker compose up -d --build

echo "Ожидание готовности admin API на http://localhost:${ADMIN_PORT} ..."
ready=0
for _ in $(seq 1 90); do
    if command -v curl >/dev/null 2>&1; then
        if curl -fsS "http://localhost:${ADMIN_PORT}/healthz" >/dev/null 2>&1; then
            ready=1
        fi
    else
        if python3 -c "import urllib.request; urllib.request.urlopen('http://localhost:${ADMIN_PORT}/healthz', timeout=3)" >/dev/null 2>&1; then
            ready=1
        fi
    fi
    if [[ "$ready" -eq 1 ]]; then
        break
    fi
    sleep 2
done

if [[ "$ready" -ne 1 ]]; then
    echo "Сервис не поднялся за 180 секунд. Логи:" >&2
    docker compose logs --tail=80 admin parser orchestrator audit >&2 || true
    exit 1
fi

cat <<EOF

Готово.
  API:    http://localhost:${ADMIN_PORT}/api/batches?site_id=12345
  Admin:  http://localhost:${ADMIN_PORT}/admin/
  Health: http://localhost:${ADMIN_PORT}/healthz
  Логи:   docker compose logs -f admin parser orchestrator audit

Учётные данные админки берутся из .env (DJANGO_ADMIN_USERNAME / DJANGO_ADMIN_PASSWORD).

Загрузить пример:
  curl -F "site_id=12345" -F "file=@sample_data/products.xlsx" \\
       http://localhost:${ADMIN_PORT}/api/uploads

Прогнать E2E smoke:
  make smoke
EOF
