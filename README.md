*This is an unofficial, community-driven project. It is not affiliated with, endorsed by, or sponsored by Flexbe Inc. "Flexbe" is a trademark of its respective owner.*

# Flexbe Product Sync Gateway

Асинхронный шлюз синхронизации товарных фидов с Flexbe Ecommerce API:
загрузка XLSX/JSON → валидация → Kafka → пакетная отправка товаров → аудит.
Django + Unfold для админки, четыре независимых воркера, PostgreSQL с
партиционированной аналитикой и Kafka (KRaft).

Проект рассчитан на хост **2 CPU / 4 GB RAM** и запускается одной командой.

## Содержание

- [Быстрый старт](#быстрый-старт)
- [Демонстрация за 2 минуты](#демонстрация-за-2-минуты)
- [Как это работает](#как-это-работает)
- [Сервисы](#сервисы)
- [API](#api)
- [Команды](#команды)
- [Конфигурация](#конфигурация)
- [Тесты и качество](#тесты-и-качество)
- [Производительность](#производительность)
- [Локальные сценарии](#локальные-сценарии)
- [Диагностика](#диагностика)
- [Решения и ограничения](#решения-и-ограничения)
- [Структура репозитория](#структура-репозитория)
- [Документация](#документация)

## Быстрый старт

Нужны Docker (Compose v2) и Python 3.13 с [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env      # make up сделает это сам, если .env нет
make up
```

`make up`:

1. создаёт `.env` из `.env.example` (если файла нет);
2. собирает образы `admin`, `parser`, `orchestrator`, `audit`;
3. поднимает `postgres`, `kafka` и одноразовый `kafka-init` (топики);
4. применяет Django-миграции и Alembic-миграции при старте контейнеров;
5. ждёт `http://localhost:8080/healthz` и печатает адреса.

Открыть:

| Что | Адрес |
|---|---|
| API | <http://localhost:8080/api/batches?site_id=12345> |
| Админка | <http://localhost:8080/admin/> |
| Health | <http://localhost:8080/healthz> |

По умолчанию в `.env.example` включён `FLEXBE_MOCK=1` — встроенный
детерминированный мок, реальные запросы во Flexbe не выполняются. Логин в
админку — `DJANGO_ADMIN_USERNAME` / `DJANGO_ADMIN_PASSWORD` из `.env`
(`admin` / `admin` в примере). **Смените пароль перед публикацией.**

## Демонстрация за 2 минуты

```bash
make samples   # перегенерировать sample_data/products.{xlsx,json}
```

Загрузить фид:

```bash
curl -F "site_id=12345" -F "file=@sample_data/products.xlsx" \
     http://localhost:8080/api/uploads
```

Ответ — `202` с `batch_id`. Дальше:

```bash
curl http://localhost:8080/api/batches/<batch_id>       # статус и счётчики
curl "http://localhost:8080/api/analytics/summary?site_id=12345"
make smoke                                              # E2E: upload → COMPLETED → analytics
```

Полный цикл обычно занимает 2–5 секунд на моке:

```text
Uploaded: batch 9f0c...
Batch 9f0c...: COMPLETED, total=152, valid=150, invalid=2,
created=150, updated=0, failed=0
Analytics rows: 3
E2E OK: batch 9f0c... COMPLETED, created=150, updated=0, failed=0
```

Что посмотреть в админке:

* **Upload batches** — статус-бейдж, прогресс строк, inline staging-товары;
  действия «Retry failed products» и «Download source file».
* **Staging products** — фильтры по статусу/формату/site_id, поиск по артикулу,
  причина ошибки и pretty-print `raw_data` (исходная строка файла).

## Как это работает

```mermaid
flowchart LR
    U[Клиент] -->|multipart| A[admin<br/>Django + Unfold]
    A -->|file.uploaded| K[(Kafka)]
    K -->|file.uploaded| P[parser]
    P -->|staging + batch.parsed| PG[(PostgreSQL)]
    K -->|batch.parsed| O[orchestrator]
    O -->|httpx / mock| F[Flexbe API]
    O -->|batch.synced / product.failed| K
    O -->|statuses + sync map| PG
    K -->|все события| AU[audit]
    AU -->|COPY| PG
```

1. **admin** сохраняет файл в volume `uploads`, пишет батч в `ingestion` и
   публикует `file.uploaded`. HTTP-ответ не ждёт парсинга (202).
2. **parser** читает файл потоково (`openpyxl` / `ijson`), валидирует строки,
   пишет staging через `COPY` в одной транзакции и публикует `batch.parsed`.
3. **orchestrator** режет товары на порции по 50, резолвит категории,
   создаёт/обновляет товары во Flexbe, ведёт `product_sync_map` и публикует
   `batch.synced` / `product.failed`.
4. **audit** подписан на все топики, буферизует события (1000 шт. / 5 сек) и
   пишет их `COPY` в партиционированную `analytics.sync_events`.

### Гарантии

| Инвариант | Как обеспечен |
|---|---|
| Ни один товар не создаётся дважды | `product_sync_map (site_id, vendor_code)` → update вместо create |
| At-least-once | Inbox `processed_events` в схемах `parser`/`orchestrator` |
| Нет частичного батча | staging удаляется и вставляется в одной транзакции |
| Offset не теряется | commit только после commit транзакции |
| Ошибки не теряются | DLQ `file.uploaded.dlq` / `batch.parsed.dlq` + `raw_data` |
| Некорректные строки видны | `FAILED_PERMANENT` + `error_code=invalid_row` |

## Сервисы

| Сервис | Порт | Роль | Схема |
|---|---|---|---|
| `admin` | 8080 → 8000 | Django ASGI, JSON API, Unfold admin | `ingestion` |
| `parser` | — | XLSX/JSON → staging | `parser` |
| `orchestrator` | — | staging → Flexbe | `orchestrator` |
| `audit` | — | события → аналитика | `analytics` |
| `postgres` | 5432 (внутри) | OLTP + analytics | все 4 |
| `kafka` | 9092 (внутри) | транспорт событий | — |
| `kafka-init` | — | одноразовое создание топиков | — |

Лимиты: 1.65 CPU и ~1.8 GB RAM на долгоживущие контейнеры.

## API

Полный контракт с примерами — [`docs/api.md`](docs/api.md).

| Метод | Путь | Назначение |
|---|---|---|
| `POST` | `/api/uploads` | загрузка файла, `202` |
| `GET` | `/api/batches/{id}` | статус и счётчики батча |
| `GET` | `/api/batches?site_id=&limit=&cursor=` | список с курсором |
| `POST` | `/api/batches/{id}/retry` | повтор неудачных товаров |
| `GET` | `/api/batches/{id}/file` | скачать исходный файл |
| `GET` | `/api/analytics/summary` | дневные агрегаты |
| `GET` | `/healthz` | health-check |

Пример ошибки:

```json
{ "error": { "code": "payload_too_large", "message": "Файл больше 50 MB" } }
```

## Команды

```bash
make help      # список целей
make up        # собрать и запустить, дождаться health
make ps        # статус контейнеров
make logs      # логи admin/parser/orchestrator/audit
make down      # остановить, данные сохранить
make reset     # остановить и удалить volumes (БД, Kafka, uploads)
make topics    # пересоздать топики (идемпотентно)
make samples   # сгенерировать sample_data/products.{xlsx,json}
make smoke     # E2E smoke против запущенного стека
make test      # unit-тесты без Docker
make lint      # ruff + mypy
make fmt       # ruff --fix + format
```

## Конфигурация

Все переменные — в `.env` (шаблон: `.env.example`), подробные комментарии внутри.

| Группа | Ключевые переменные |
|---|---|
| PostgreSQL | `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` |
| Kafka | `KAFKA_BOOTSTRAP`, `KAFKA_CONSUMER_GROUP_*` |
| Django | `ADMIN_PORT`, `DJANGO_SECRET_KEY`, `DJANGO_ADMIN_*`, `MAX_UPLOAD_SIZE_MB` |
| Flexbe | `FLEXBE_API_BASE_URL`, `FLEXBE_API_KEY`, `FLEXBE_MOCK`, `FLEXBE_CONCURRENCY`, `FLEXBE_MAX_ATTEMPTS`, `FLEXBE_PRICE_MULTIPLIER` |
| Orchestrator | `ORCH_BATCH_SIZE`, `ORCH_FAILED_THRESHOLD` |
| Parser | `PARSER_MAX_ROWS`, `PARSER_CHUNK_SIZE` |
| Audit | `AUDIT_BUFFER_SIZE`, `AUDIT_FLUSH_INTERVAL_SECONDS`, `ANALYTICS_PARTITION_*` |
| Логи | `LOG_LEVEL` |

`.env` в `.gitignore`. В репозитории — только `.env.example` без секретов.

## Тесты и качество

```bash
make test    # pytest: shared, admin, parser, orchestrator, audit (SQLite, без Docker)
make lint    # ruff check . && mypy shared
make smoke   # E2E против запущенного compose
```

Покрыто unit-тестами:

* схемы и версии Kafka-событий (`shared`);
* стриминговые парсеры XLSX/JSON, лимит строк, битые данные;
* валидатор: обязательные поля, дубли артикулов, «мягкие» предупреждения;
* API загрузки/списка/retry на Django `AsyncClient` (SQLite);
* Flexbe-клиент через `respx`: 200/401/429/5xx, повторы, таймауты;
* маппинг товара, нарезка порций, идемпотентность мок-клиента;
* audit-буфер, маппинг событий, имена партиций.

Интеграционные тесты с testcontainers помечаются `@pytest.mark.integration`
(конфигурация готова, запуск: `uv run pytest -m integration`).

## Производительность

Замеры на локальной ВМ (2 vCPU) с `FLEXBE_MOCK=1`, полный стек в Docker:

| Сценарий | Измерено | Цель SPEC §13.3 |
|---|---|---|
| `POST /api/uploads`, 150 строк | 34–87 ms | < 500 ms |
| Полный цикл 10 000 товаров (upload → COMPLETED) | ~5.5 s | < 5 min |
| Валидные строки в батче | 10 000 / 10 002 | — |
| Повторная загрузка 150 товаров | `created=0`, `updated=150` | без дублей |

Агрегат по 300k строк аналитики отдельно не нагружался; схема и индексы
рассчитаны на этот объём (см. ADR-001). В покое `docker stats` показывает
≈750 MB суммарно (Kafka ~500 MB, приложения ~180 MB) — в пределах бюджета
2.15 GB.

## Локальные сценарии

<details>
<summary><b>Работа с реальным Flexbe API</b></summary>

1. Сгенерируйте API-ключ в панели Flexbe (настройки сайта → API) и укажите его
   в `FLEXBE_API_KEY`. Клиент передаёт его заголовком `x-api-key`.
2. В `.env` установите `FLEXBE_MOCK=0`; `FLEXBE_DEFAULT_SITE_ID` и `site_id`
   при загрузке должны совпадать с id проекта во Flexbe.
3. `FLEXBE_API_BASE_URL` по умолчанию — `https://api.flexbe.com`. При
   необходимости поправьте `FLEXBE_PRICE_MULTIPLIER` (цена передаётся в рублях).
4. `docker compose up -d --build orchestrator`.

Проверка ключа и доступа:

```bash
curl -s https://api.flexbe.com/auth/me -H "x-api-key: $FLEXBE_API_KEY"
curl -s https://api.flexbe.com/sites/834173/ecommerce/categories \
  -H "x-api-key: $FLEXBE_API_KEY"
```

Ответ `404` означает неверный путь, `401/403` — неверный ключ. При ошибке батч
получает статус `FAILED` и `error_message`, а строки — `FAILED`; после
исправления ключа повторите батч через `POST /api/batches/{id}/retry`.
Категории только маппятся на существующие; отсутствующая даёт `product.failed` с
`error_code=category_not_found`.
</details>

<details>
<summary><b>Доступ к PostgreSQL и Kafka с хоста</b></summary>

```bash
cp docker-compose.override.yml.example docker-compose.override.yml
make down && make up
```

PostgreSQL — `localhost:5432`, Kafka external listener — `localhost:9094`.
</details>

<details>
<summary><b>Обслуживание партиций аналитики</b></summary>

Функции ставятся один раз:

```bash
docker compose exec -T postgres psql -U flexbe -d flexbe < infra/postgres/partition_cron.sql
docker compose exec -T postgres psql -U flexbe -d flexbe \
  -c "SELECT analytics.ensure_analytics_partitions(2);"
docker compose exec -T postgres psql -U flexbe -d flexbe \
  -c "SELECT analytics.drop_old_analytics_partitions(30);"
```

Хостовый cron — пример в шапке `infra/postgres/partition_cron.sql`.
Audit Sink также создаёт недостающую партицию на лету.
</details>

<details>
<summary><b>Повторная загрузка и идемпотентность</b></summary>

Повторная загрузка того же файла создаёт **новый батч** (новый UUID), но не
дублирует товары: `product_sync_map` превращает create в update. Повторный
`POST /api/batches/{id}/retry` не сбрасывает строки, отклонённые валидатором.
</details>

## Диагностика

<details>
<summary><b>make up не дождался health</b></summary>

```bash
make ps
make logs
docker compose logs --tail=100 postgres kafka kafka-init
```

Частые причины: занят порт 8080 (`ADMIN_PORT=8081` в `.env`), не поднялся
Kafka (`kafka-init` завершился с ошибкой — `make topics`), старые volumes
несовместимы (`make reset`).
</details>

<details>
<summary><b>Батч завис в UPLOADED / PARSING</b></summary>

```bash
docker compose logs -f parser
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic file.uploaded --from-beginning --max-messages 1
```

Если топиков нет — `make topics`. Если парсер пишет `file_not_found` — проверьте
volume `uploads` и `UPLOADS_ROOT`.
</details>

<details>
<summary><b>no partition of relation "sync_events" found</b></summary>

Audit попытается создать партицию сам. Если нет — создайте вручную:

```bash
docker compose exec postgres psql -U flexbe -d flexbe \
  -c "SELECT analytics.ensure_analytics_partitions(2);"
```

или создайте таблицу-партицию для нужного месяца по образцу миграции
`services/audit/alembic/versions/0001_sync_events.py`.
</details>

<details>
<summary><b>Upload возвращает 415</b></summary>

Поддерживаются только `.xlsx`/`.xlsm`/`.json`. Если передаёте
`source_format`, он должен совпадать с расширением. MIME проверяется по
списку в `services/admin/ingestion/views.py`.
</details>

## Решения и ограничения

* **Почему не ClickHouse** — `docs/adr/001-analytics-storage.md`: 300k строк,
  дефицит RAM, одна СУБД и одни миграции важнее колоночного ускорения.
* **Границы схем** — `docs/adr/002-cross-service-data-access.md`: таблицы
  `ingestion` объявлены стабильным контрактом; parser/orchestrator пишут только
  оговорённые колонки, каждая служба владеет своими миграциями.
* **Один консьюмер = один процесс**: последовательная обработка упрощает
  коммит offset'ов и укладывается в 2 CPU.
* **Мок Flexbe** (`FLEXBE_MOCK=1`) предназначен только для локальной
  демонстрации; для реальной задачи — `0` и реальный ключ.
* **Ограничения MVP**: один вариант SKU на товар, категории не создаются,
  файл ≤50 MB, батч ≤100k строк, секреты в `.env` (TODO: Docker secrets).
* **Ошибка публикации после commit**: если событие не удалось отправить,
  Inbox-маркер удаляется, сообщение переобработается (at-least-once). Между
  commit БД и publish есть микроокно, задокументированное в `docs/architecture.md`.

## Структура репозитория

```text
flexbe_sync_gateaway/
├── services/
│   ├── admin/           # Django ASGI, API, Unfold admin, ingestion schema
│   ├── parser/          # Kafka consumer, xlsx/json, validator, COPY
│   ├── orchestrator/    # Flexbe client, batching, sync map, Inbox
│   └── audit/           # multi-topic consumer, buffer, partitioned analytics
├── shared/              # event schemas, settings, logging, Kafka publisher
├── infra/
│   ├── postgres/        # init.sql (схемы), partition_cron.sql
│   └── kafka/           # create_topics.sh, server.properties
├── scripts/             # dev-up, dev-down, smoke, make_samples.py
├── tests/e2e/smoke.py   # end-to-end проверка
├── sample_data/         # products.xlsx / products.json (одинаковые данные)
├── docs/                # architecture, api, kafka-topics, ADR
├── docker-compose.yml
├── Makefile
└── pyproject.toml       # uv workspace
```

## Документация

* [`SPEC.md`](SPEC.md) — техническая спецификация.
* [`DEVELOPMENT_PLAN.md`](DEVELOPMENT_PLAN.md) — план этапов и DoD.
* [`docs/architecture.md`](docs/architecture.md) — потоки, схемы, инварианты.
* [`docs/api.md`](docs/api.md) — эндпоинты, коды ошибок, примеры.
* [`docs/kafka-topics.md`](docs/kafka-topics.md) — топики, сообщения, DLQ.
* [`docs/adr/001-analytics-storage.md`](docs/adr/001-analytics-storage.md),
  [`docs/adr/002-cross-service-data-access.md`](docs/adr/002-cross-service-data-access.md).
