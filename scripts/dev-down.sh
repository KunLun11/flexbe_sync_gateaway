#!/usr/bin/env bash
# Stop the stack. Pass --volumes to also delete PostgreSQL/Kafka/uploads data.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ "${1:-}" == "--volumes" ]]; then
    docker compose down --volumes --remove-orphans
else
    docker compose down --remove-orphans
fi
