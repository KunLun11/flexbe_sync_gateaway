*This is an unofficial, community-driven project. It is not affiliated with, endorsed by, or sponsored by Flexbe Inc. "Flexbe" is a trademark of its respective owner.*

# Flexbe Product Sync Gateway

Сервис синхронизации товарных фидов с Flexbe Ecommerce API: загрузка XLSX/JSON,
валидация, постановка в очередь и пакетная отправка товаров через Kafka.

## Архитектура

```mermaid
flowchart LR
    U[Пользователь] -->|multipart| D[admin<br/>Django]
    D -->|file.uploaded| K[(Kafka)]
    K --> P[parser]
    P -->|batch.parsed| K
    K --> O[orchestrator]
    O -->|httpx| F[Flexbe API]
    O -->|batch.synced / product.failed| K
    K --> A[audit]
```

- `services/admin` — приём файлов и веб-админка (схема `ingestion`).
- `services/parser` — разбор XLSX/JSON и запись в staging (схема `parser`).
- `services/orchestrator` — синхронизация с Flexbe API (схема `orchestrator`).
- `services/audit` — append-only журнал событий (схема `analytics`).
- `shared` — общие Pydantic-схемы Kafka-событий, настройки и логирование.
- `infra` — конфигурация PostgreSQL и Kafka.

## Требования

- Python 3.13 и [uv](https://docs.astral.sh/uv/)
- Docker и Docker Compose v2

## Запуск

```bash
cp .env.example .env
uv sync
docker compose up -d
docker compose exec kafka bash /opt/kafka/create_topics.sh
```

Проверка инфраструктуры:

```bash
docker compose ps
docker compose exec postgres psql -U flexbe -d flexbe -c '\dn'
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Для доступа к PostgreSQL и Kafka с хоста скопируйте `docker-compose.override.yml.example`
в `docker-compose.override.yml`.

## Проверки

```bash
uv run ruff check .
uv run mypy shared
uv run pytest shared/tests -q
```

## Документация

- `SPEC.md` — спецификация системы.
- `DEVELOPMENT_PLAN.md` — план разработки по этапам.
- `docs/api.md`, `docs/architecture.md`.
