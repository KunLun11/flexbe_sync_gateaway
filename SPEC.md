# 📘 Flexbe Product Sync Gateway — Техническая спецификация

**Версия:** 1.1  
**Стек:** Python 3.12 · Django (Unfold, ASGI) · Kafka · PostgreSQL · Docker Compose  
**Железо:** 2 CPU / 4 GB RAM / 25 GB диск

> **Изменения в 1.1:** убран ClickHouse. Аналитика перенесена в схему `analytics` PostgreSQL с декларативным партиционированием (см. §17). Контейнеров: 6 (было 7). Бюджет RAM: ~2.15 GB (запас ~1.85 GB). Бюджет диска: запас ~11 GB.

---

## 1. Обзор

### 1.1. Назначение

Система принимает товарные фиды в форматах **Excel (.xlsx) и JSON**, валидирует их, приводит к единой внутренней схеме и синхронизирует с Flexbe через Ecommerce API. Обеспечивает идемпотентность (повторная загрузка не создаёт дублей), надёжную доставку событий через Kafka и аудит всех операций.

### 1.2. Цели проекта (в порядке приоритета)

1. **Надёжная синхронизация**: ни один товар не теряется, ни один не создаётся дважды.
2. **Асинхронность на всех уровнях**: HTTP-запрос на загрузку файла возвращается за <1 сек, независимо от размера файла.
3. **Разделение OLTP и OLAP**: PostgreSQL для транзакционного состояния, отдельная схема `analytics` с партиционированием — для аудита и отчётов.
4. **Демонстрация навыков**: async Python, Kafka, PostgreSQL SQL/DDL (включая partitioning), Django, Docker Compose.
5. **Работа в 2 CPU / 4 GB**: жёсткие лимиты на каждый контейнер.

### 1.3. Границы проекта (что НЕ входит)

- Kubernetes, Helm-чарты, мониторинг (Prometheus/Grafana), MinIO/S3.
- ClickHouse (обоснование отказа — §17).
- Аутентификация пользователей (Django admin — единственный вход).
- Платёжные сценарии, биллинг, multi-tenancy beyond `site_id`.
- UI для редактирования товаров: только загрузка файлов и просмотр статусов.

---

## 2. Глоссарий

| Термин | Определение |
|---|---|
| **Фид** | Входной файл (xlsx/json) с товарами |
| **Батч (Batch)** | Одна загрузка одного файла; имеет UUID и статус |
| **Staging** | Промежуточная таблица товаров, распарсенных из файла |
| **Sync** | Процесс отправки товара в Flexbe (create или update) |
| **Vendor code** | Артикул товара; естественный ключ для идемпотентности |
| **Site ID** | Идентификатор магазина во Flexbe (обязателен во всех API-вызовах) |
| **Inbox** | Таблица обработанных событий (защита от дублей Kafka) |
| **DLQ** | Dead Letter Queue — топик для необработанных событий |
| **Partition** | Секция таблицы PostgreSQL по диапазону дат |

---

## 3. Архитектура

### 3.1. Компонентная диаграмма

```
                    ┌─────────────────────────────────────────────┐
                    │             Django Service (350 MB)         │
                    │  ┌─────────────┐  ┌────────────────────┐    │
  Пользователь ────►│  │ /admin/     │  │ /api/uploads (async)│   │
                    │  │ Unfold UI   │  │ /api/batches        │   │
                    │  └─────────────┘  └────────────────────┘    │
                    │  FileStorage (local FS) + Django ORM         │
                    └──────────────┬──────────────────────────────┘
                                   │
                                   ▼  publish  ┌──────────────────────┐
                              [Kafka]─────────►│ Parser Worker        │
                                   ▲           │ (200 MB, async)      │
                                   │           └──────────┬───────────┘
                                   │                      │ staging INSERT (asyncpg)
                                   │                      ▼
                                   │           ┌──────────────────────┐
                                   │           │   PostgreSQL (350MB) │
                                   │           │   OLTP state +       │
                                   │           │   analytics schema   │
                                   │           └──────────────────────┘
                                   │                      ▲
                                   │                      │ status UPDATE
                                   │           ┌──────────────────────┐
                                   └──────────►│ Sync Orchestrator    │
                                               │ (150 MB, async)      │
                                               └──────────┬───────────┘
                                                          │ httpx
                                                          ▼
                                               ┌──────────────────────┐
                                               │  Flexbe Ecommerce API│
                                               │  POST /batch (≤50)   │
                                               └──────────────────────┘
                                   │
                                   ▼  все события  ┌──────────────────────┐
                              [Kafka]─────────────►│ Audit Sink           │
                                                   │ (150 MB, async)      │
                                                   └──────────┬───────────┘
                                                              │ COPY batch
                                                              ▼
                                                   ┌──────────────────────┐
                                                   │ PostgreSQL           │
                                                   │ schema analytics     │
                                                   │ (partitioned)        │
                                                   └──────────────────────┘
```

### 3.2. Принципы

1. **Сервисы не читают таблицы друг друга** — только Kafka-события и API.
2. **Каждый сервис владеет своей схемой в PostgreSQL**.
3. **At-least-once delivery** — везде Inbox-паттерн для идемпотентности.
4. **Один uvicorn-воркер** на сервис (2 CPU не позволяют больше).
5. **Жёсткие `mem_limit`/`cpus`** в Compose.
6. **Разделение OLTP и OLAP на уровне схем**: `ingestion`/`orchestrator`/`parser` — транзакционные, `analytics` — append-only с партиционированием.

### 3.3. Список контейнеров

| Сервис | Роль | Образ | CPU | RAM |
|---|---|---|---|---|
| `postgres` | OLTP + Analytics | `postgres:16-alpine` | 0.5 | 350 MB |
| `kafka` | Брокер | `bitnami/kafka:3.7` | 0.4 | 600 MB |
| `django` | Admin + Ingestion | Python 3.12-slim | 0.25 | 350 MB |
| `parser` | File → Staging | Python 3.12-slim | 0.2 | 200 MB |
| `orchestrator` | Staging → Flexbe | Python 3.12-slim | 0.15 | 150 MB |
| `audit` | Events → analytics | Python 3.12-slim | 0.15 | 150 MB |
| **Итого** | | | **1.65** | **~2.15 GB** |

Остаток: 0.35 CPU + **~1.85 GB RAM** (запас на OS, GC, пики парсинга). Диск: запас **~11 GB**.

---

## 4. Модель данных

### 4.1. PostgreSQL — схема `ingestion` (владелец: Django)

```sql
CREATE SCHEMA ingestion;
SET search_path TO ingestion;

CREATE TABLE upload_batches (
    id                UUID PRIMARY KEY,
    site_id           BIGINT NOT NULL,
    source_format     TEXT NOT NULL CHECK (source_format IN ('xlsx','json')),
    original_filename TEXT NOT NULL,
    storage_path      TEXT NOT NULL,
    file_size_bytes   BIGINT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'UPLOADED'
                       CHECK (status IN ('UPLOADED','PARSING','PARSED','PARSING_FAILED',
                                         'SYNCING','COMPLETED','FAILED')),
    total_rows        INT,
    valid_rows        INT,
    invalid_rows      INT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    parsed_at         TIMESTAMPTZ,
    completed_at      TIMESTAMPTZ
);
CREATE INDEX ix_batches_site_created ON upload_batches (site_id, created_at DESC);

CREATE TABLE staging_products (
    id                BIGSERIAL PRIMARY KEY,
    batch_id          UUID NOT NULL REFERENCES upload_batches(id) ON DELETE CASCADE,
    row_number        INT NOT NULL,
    vendor_code       TEXT NOT NULL,
    name              TEXT NOT NULL,
    description       TEXT,
    price             NUMERIC(12,2),
    quantity          INT,
    category_name     TEXT,
    raw_data          JSONB NOT NULL,
    status            TEXT NOT NULL DEFAULT 'PENDING'
                       CHECK (status IN ('PENDING','SYNCED','FAILED','FAILED_PERMANENT')),
    flexbe_product_id BIGINT,
    attempt_count     INT NOT NULL DEFAULT 0,
    error_message     TEXT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (batch_id, vendor_code)
);
CREATE INDEX ix_staging_batch_status ON staging_products (batch_id, status);
CREATE INDEX ix_staging_vendor       ON staging_products (vendor_code);
```

**Замечания:**
- `storage_path` — относительный путь; `FileStorage`-абстракция маппит его в URL.
- `raw_data` — критично для дебага: если парсер неправильно интерпретировал колонку, видно исходные значения.
- `UNIQUE (batch_id, vendor_code)` — внутри одного файла артикулы уникальны; дубликаты отклоняются на этапе парсинга.

### 4.2. PostgreSQL — схема `orchestrator` (владелец: Sync Orchestrator)

```sql
CREATE SCHEMA orchestrator;
SET search_path TO orchestrator;

CREATE TABLE product_sync_map (
    vendor_code       TEXT NOT NULL,
    site_id           BIGINT NOT NULL,
    flexbe_product_id BIGINT NOT NULL,
    last_synced_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (site_id, vendor_code)
);

CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sync_attempts (
    id                  BIGSERIAL PRIMARY KEY,
    batch_id            UUID NOT NULL,
    staging_product_id  BIGINT NOT NULL,
    attempt_number      INT NOT NULL,
    http_status         INT,
    error_code          TEXT,
    error_message       TEXT,
    duration_ms         INT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_attempts_batch ON sync_attempts (batch_id, created_at DESC);
```

### 4.3. PostgreSQL — схема `parser` (владелец: Parser Worker)

```sql
CREATE SCHEMA parser;
SET search_path TO parser;

CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Inbox в каждой схеме отдельно: у каждого консьюмера свой набор топиков, смешивание создаёт лишние конфликты.

### 4.4. PostgreSQL — схема `analytics` (владелец: Audit Sink)

**Замена ClickHouse.** Append-only таблица с декларативным партиционированием по месяцам. Retention — `DROP PARTITION` (мгновенно, без bloat и autovacuum).

```sql
CREATE SCHEMA analytics;

-- Родительская таблица (не хранит данные — только описывает схему)
CREATE TABLE analytics.sync_events (
    event_id      UUID NOT NULL,
    event_type    TEXT NOT NULL,
    batch_id      UUID,
    site_id       BIGINT NOT NULL,
    vendor_code   TEXT,
    status        TEXT,
    error_code    TEXT,
    duration_ms   INT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

-- Партиции по месяцам (пример; создаются миграцией на 3 месяца вперёд)
CREATE TABLE analytics.sync_events_2026_11
    PARTITION OF analytics.sync_events
    FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');

CREATE TABLE analytics.sync_events_2026_12
    PARTITION OF analytics.sync_events
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

CREATE TABLE analytics.sync_events_2027_01
    PARTITION OF analytics.sync_events
    FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');

-- Индексы на родителе наследуются всеми партициями
CREATE INDEX ix_sync_events_site_time ON analytics.sync_events (site_id, created_at, event_type);
CREATE INDEX ix_sync_events_batch     ON analytics.sync_events (batch_id);
CREATE INDEX ix_sync_events_vendor    ON analytics.sync_events (vendor_code) WHERE vendor_code IS NOT NULL;

-- View для дашборда (не MATERIALIZED — на нашем объёме VIEW отвечает за 10–20 ms)
CREATE VIEW analytics.sync_events_daily AS
SELECT
    site_id,
    date_trunc('day', created_at)::date AS day,
    event_type,
    status,
    count(*)              AS cnt,
    sum(duration_ms)      AS total_duration_ms,
    avg(duration_ms)::int AS avg_duration_ms
FROM analytics.sync_events
GROUP BY site_id, day, event_type, status;
```

**Обслуживание партиций** (cron-джоб или `pg_cron`, раз в сутки):
- Создать партицию на 2 месяца вперёд, если её нет.
- Удалить партиции старше 30 дней: `DROP TABLE analytics.sync_events_2026_10;`

Почему `VIEW`, а не `MATERIALIZED VIEW`:
- На 300k строк (`10k событий/день × 30 дней`) `VIEW` с индексом `(site_id, created_at, event_type)` отвечает за 10–20 ms.
- `MATERIALIZED VIEW` требует `REFRESH` (до PG 13 — полный пересчёт, с 13+ — `CONCURRENTLY` с ограничениями). Это операционная сложность без выигрыша на нашем объёме.
- Переход на MV — одна миграция, если понадобится.

Почему `PARTITION BY RANGE`:
- Retention через `DROP PARTITION` — O(1) и без autovacuum-нагрузки.
- Аналитические запросы с `WHERE created_at >= ...` используют partition pruning — читают только нужные месяцы.

### 4.5. Миграции

| Схема | Инструмент | Причина |
|---|---|---|
| `ingestion` | Django migrations | Владелец — Django-сервис |
| `parser` | Alembic | Владелец — Parser Worker (asyncpg) |
| `orchestrator` | Alembic | Владелец — Orchestrator (asyncpg) |
| `analytics` | Alembic | Владелец — Audit Sink (asyncpg) |

`infra/postgres/init.sql` создаёт только схемы (`CREATE SCHEMA ...`); таблицы создаются миграциями соответствующих сервисов при старте. Это позволяет запускать сервисы в любом порядке и повторно применять миграции идемпотентно.

---

## 5. Kafka

### 5.1. Топики

| Топик | Партиции | Ключ | Retention | Producer |
|---|---|---|---|---|
| `file.uploaded` | 3 | `batch_id` | 7d | Django |
| `batch.parsed` | 3 | `batch_id` | 7d | Parser |
| `batch.synced` | 3 | `batch_id` | 7d | Orchestrator |
| `product.failed` | 3 | `vendor_code` | 30d | Orchestrator |
| `file.uploaded.dlq` | 1 | — | 30d | Parser |
| `batch.parsed.dlq` | 1 | — | 30d | Orchestrator |

Партиционирование по `batch_id` гарантирует порядок событий одного батча. `product.failed` — по `vendor_code`, чтобы повторы одного товара шли в одну партицию.

### 5.2. Схемы сообщений (JSON)

**`file.uploaded`**

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "file.uploaded",
  "occurred_at": "2026-11-28T12:00:00.000Z",
  "version": 1,
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "source_format": "xlsx",
  "storage_path": "uploads/2026/11/3a1b2c3d-products.xlsx"
}
```

**`batch.parsed`**

```json
{
  "event_id": "660f9500-...",
  "event_type": "batch.parsed",
  "occurred_at": "2026-11-28T12:00:15.000Z",
  "version": 1,
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "total_rows": 500,
  "valid_rows": 498,
  "invalid_rows": 2,
  "status": "PARSED"
}
```

**`batch.synced`**

```json
{
  "event_id": "770a0600-...",
  "event_type": "batch.synced",
  "occurred_at": "2026-11-28T12:01:30.000Z",
  "version": 1,
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "created_count": 450,
  "updated_count": 45,
  "failed_count": 3,
  "duration_ms": 74000
}
```

**`product.failed`**

```json
{
  "event_id": "880b1700-...",
  "event_type": "product.failed",
  "occurred_at": "2026-11-28T12:01:25.000Z",
  "version": 1,
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "staging_product_id": 12345,
  "vendor_code": "SKU-0042",
  "error_code": "validation_error",
  "error_message": "Flexbe: name is too long (max 512 chars)",
  "attempts": 3
}
```

**Соглашения:**
- `version` — для эволюции схемы; консьюмеры проверяют и логируют несовпадения.
- `event_id` — UUID, генерируется продюсером; используется в Inbox.
- Все поля в snake_case, timestamps в ISO 8601 UTC.

### 5.3. Конфигурация брокера

```properties
process.roles=broker,controller
num.partitions=3
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
log.retention.hours=24
log.segment.bytes=104857600
log.retention.check.interval.ms=300000
num.network.threads=2
num.io.threads=2
```

JVM: `KAFKA_HEAP_OPTS="-Xmx512m -Xms256m"`.

---

## 6. API контракты (Django)

### 6.1. `POST /api/uploads`

Загрузка фида. Content-Type: `multipart/form-data`.

**Поля:**
- `file` (обязательно): .xlsx/.json, до 50 MB.
- `site_id` (обязательно, form field): BIGINT.
- `source_format` (опционально): `xlsx`|`json`; если не указан — определяется по расширению.

**Ответ 202 Accepted:**

```json
{
  "batch_id": "3a1b2c3d-...",
  "status": "UPLOADED",
  "status_url": "/api/batches/3a1b2c3d-..."
}
```

**Ошибки:**
- `400` — неверный формат / отсутствует `file` / `site_id`.
- `413` — файл > 50 MB.
- `415` — MIME-тип не поддерживается.

### 6.2. `GET /api/batches/{batch_id}`

**Ответ 200:**

```json
{
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "source_format": "xlsx",
  "status": "SYNCING",
  "total_rows": 500,
  "valid_rows": 498,
  "invalid_rows": 2,
  "created_count": 200,
  "updated_count": 10,
  "failed_count": 1,
  "created_at": "2026-11-28T12:00:00Z",
  "parsed_at": "2026-11-28T12:00:15Z",
  "completed_at": null
}
```

### 6.3. `GET /api/batches?site_id=...&limit=20`

Список батчей (пагинация курсором по `created_at DESC`).

### 6.4. `POST /api/batches/{batch_id}/retry`

Повторная синхронизация товаров со статусом `FAILED`. Сбрасывает `attempt_count=0`, `status=PENDING` и публикует `batch.parsed` повторно.

**Ответ 202:**

```json
{ "batch_id": "...", "requeued": 3 }
```

### 6.5. `GET /api/analytics/summary?site_id=...&from=...&to=...`

Прокси к `analytics.sync_events_daily` — для админ-дашборда. Опционально; в MVP можно отдавать данные через Django admin.

### 6.6. Django admin (Unfold)

- `UploadBatch`: list с progress bar по статусу, inline `StagingProduct`.
- `StagingProduct`: фильтры по `status`/`batch_id`, поиск по `vendor_code`, readonly `raw_data` как JSON-pretty.
- Действия: «Retry failed» (bulk action), «Download source file».

---

## 7. Форматы входных файлов и валидация

### 7.1. Excel (.xlsx)

**Требования:**
- Первый лист, первая строка — заголовки.
- Обязательные колонки: `vendor_code`, `name`.
- Опциональные: `description`, `price`, `quantity`, `category_name`.

**Парсинг**: `openpyxl.load_workbook(read_only=True)`, `ws.iter_rows(values_only=True)`.

**Пример:**

| vendor_code | name | price | quantity | category_name |
|---|---|---|---|---|
| SKU-001 | Футболка | 1500.00 | 10 | Одежда |
| SKU-002 | Джинсы | 3500.50 | 5 | Одежда |

### 7.2. JSON

**Схема:** массив объектов с теми же полями.

```json
[
  {"vendor_code": "SKU-001", "name": "Футболка", "price": 1500.00, "category_name": "Одежда"}
]
```

**Парсинг**: `ijson.items(file, "item")` для потокового чтения массива.

### 7.3. Правила валидации

| Поле | Правило | При провале |
|---|---|---|
| `vendor_code` | непустой, ≤128 символов | строка отклоняется |
| `name` | непустой, ≤512 символов | строка отклоняется |
| `price` | ≥0, ≤ 10^10, 2 знака | `null` + warning |
| `quantity` | ≥0, целое | `null` + warning |
| `category_name` | ≤256 символов | `null` + warning |
| дубликаты `vendor_code` внутри файла | запрещены | вторая строка отклоняется |

Отклонённые строки **не теряются**: сохраняются в `staging_products` со статусом `PENDING`, `row_number` и `error_message` указывают причину. В админке — фильтр «Invalid rows». Пользователь исправляет и перезагружает.

---

## 8. Интеграция с Flexbe

### 8.1. Клиент

`FlexbeClient` (async, `httpx.AsyncClient`):
- `base_url`: `https://api.flexbe.com`.
- Заголовок `x-api-key: <FLEXBE_API_KEY>`.
- Ecommerce-пути: `GET /sites/{site_id}/ecommerce/categories`,
  `POST /sites/{site_id}/ecommerce/products/batch`.
- Таймаут: `httpx.Timeout(connect=5, read=30, write=10, pool=5)`.
- `Semaphore(3)` — не более 3 параллельных запросов.
- Методы: `upsert_batch(site_id, items)`, `list_categories(site_id)`, `get_site(site_id)`.

### 8.2. Маппинг staging → Flexbe

| staging | Flexbe payload | Примечание |
|---|---|---|
| `vendor_code` | `variants[0].sku` | — |
| `name` | `name` | — |
| `description` | `description` | — |
| `price` | `variants[0].price` | в копейках? уточнить в доке Flexbe |
| `quantity` | `variants[0].quantity` | — |
| `category_name` | `categoryIds[]` | резолвится через `list_categories` + кэш (in-memory `functools.lru_cache` TTL 1h) |
| `product_sync_map.flexbe_product_id` (если есть) | `id` | триггерит update вместо create |

### 8.3. Обработка ответа

Flexbe batch-ответ:

```json
{
  "created": [{"index": 0, "id": 101}],
  "updated": [{"index": 1, "id": 102}],
  "errors":  [{"index": 2, "message": "name too long"}]
}
```

Оркестратор маппит `index` обратно в `staging_product_id` (порядок сохраняется):
- `created`/`updated` → `status=SYNCED`, `flexbe_product_id=<id>`, upsert в `product_sync_map`.
- `errors` → `attempt_count++`; если `< 3` → `status=PENDING` (повтор), иначе `FAILED_PERMANENT` + публикация `product.failed`.

### 8.4. Ретраи

| Ошибка | Стратегия |
|---|---|
| Сеть / таймаут / 5xx | Exponential backoff `[1s, 4s, 16s]` с jitter; до 3 попыток на батч |
| 401 / 403 | Не ретраим, останавливаем консьюмер, логируем CRITICAL |
| 400 (validation) | Per-item errors → `product.failed`, остальные товары батча проходят |
| 429 (rate limit) | Ждём `Retry-After` из заголовка, если нет — 30s |

Реализация: `tenacity.retry(stop=stop_after_attempt(3), wait=wait_exponential_jitter(1, 16), retry=retry_if_exception_type((NetworkError, ServerError)))`.

---

## 9. Жизненный цикл батча

```
        upload
          │
          ▼
     ┌─────────┐
     │UPLOADED │──parser успех──►┌────────┐
     └────┬────┘                 │PARSED  │──orchestrator──►┌─────────┐
          │                      └────────┘                 │SYNCING  │
          │ parser fail                                    └────┬────┘
          ▼                                                     │
    ┌───────────────┐                                    все synced
    │PARSING_FAILED │                                           ▼
    └───────────────┘                                     ┌───────────┐
                                                          │COMPLETED  │
                                                          └───────────┘
                                                          │
                                                    retry failed
                                                          ▼
                                                    ┌──────────┐
                                                    │ SYNCING  │
                                                    └──────────┘
```

Статус `FAILED` — если >50% товаров в батче упали с permanent error (настраиваемый порог).

---

## 10. Структура репозитория

```
flexbe-sync-gateway/
├── README.md
├── docker-compose.yml
├── docker-compose.override.yml.example
├── .env.example
├── pyproject.toml                             # uv workspace root
├── uv.lock
│
├── services/
│   ├── django/
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   ├── manage.py
│   │   ├── config/
│   │   │   ├── settings.py
│   │   │   ├── urls.py
│   │   │   └── asgi.py
│   │   ├── ingestion/
│   │   │   ├── models.py
│   │   │   ├── admin.py
│   │   │   ├── views.py
│   │   │   ├── kafka.py
│   │   │   ├── storage.py
│   │   │   └── migrations/
│   │   └── tests/
│   │
│   ├── parser/
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   ├── src/parser/
│   │   │   ├── __main__.py
│   │   │   ├── consumer.py
│   │   │   ├── formats/{xlsx,json}.py
│   │   │   ├── validator.py
│   │   │   ├── writer.py
│   │   │   └── config.py
│   │   ├── alembic/
│   │   └── tests/
│   │
│   ├── orchestrator/
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   ├── src/orchestrator/
│   │   │   ├── __main__.py
│   │   │   ├── consumer.py
│   │   │   ├── batcher.py
│   │   │   ├── sync.py
│   │   │   ├── flexbe_client.py
│   │   │   ├── categories_cache.py
│   │   │   └── config.py
│   │   ├── alembic/
│   │   └── tests/
│   │
│   └── audit/
│       ├── Dockerfile
│       ├── pyproject.toml
│       ├── src/audit/
│       │   ├── __main__.py
│       │   ├── consumer.py
│       │   ├── buffer.py
│       │   ├── pg_writer.py                   # asyncpg COPY, не CH
│       │   └── config.py
│       ├── alembic/                           # schema analytics
│       └── tests/
│
├── shared/
│   ├── pyproject.toml
│   ├── src/shared/
│   │   ├── kafka_schemas.py
│   │   ├── logging.py
│   │   └── config.py
│   └── tests/
│
├── infra/
│   ├── postgres/init.sql                      # CREATE SCHEMA ingestion/parser/orchestrator/analytics
│   ├── postgres/partition_cron.sql            # обслуживание партиций
│   └── kafka/server.properties
│
├── sample_data/
│   ├── products.xlsx
│   └── products.json
│
└── docs/
    ├── architecture.md
    ├── adr/
    │   └── 001-analytics-storage.md           # ADR: почему PostgreSQL, а не ClickHouse
    ├── kafka-topics.md
    └── api.md
```

**Ключевые решения структуры:**
- **uv workspace**: `shared/` — общий пакет с Pydantic-схемами событий и настройками.
- **Alembic в каждом воркере**: у каждого своя схема. Django-миграции — только для схемы `ingestion`.
- **`sample_data/`**: два файла с одинаковыми товарами в разных форматах.
- **`docs/adr/`**: Architecture Decision Record — обоснование выбора технологий.

---

## 11. Конфигурация (.env)

```dotenv
# --- Postgres ---
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_USER=flexbe
POSTGRES_PASSWORD=changeme
POSTGRES_DB=flexbe

# --- Kafka ---
KAFKA_BOOTSTRAP=kafka:9092
KAFKA_CONSUMER_GROUP_PARSER=parser-worker
KAFKA_CONSUMER_GROUP_ORCH=orchestrator-worker
KAFKA_CONSUMER_GROUP_AUDIT=audit-worker

# --- Django ---
DJANGO_SECRET_KEY=...
DJANGO_DEBUG=false
DJANGO_ALLOWED_HOSTS=*
MEDIA_ROOT=/data/uploads
MAX_UPLOAD_SIZE_MB=50

# --- Flexbe ---
FLEXBE_API_BASE_URL=https://api.flexbe.com
FLEXBE_API_KEY=...
FLEXBE_DEFAULT_SITE_ID=12345
FLEXBE_CONCURRENCY=3
FLEXBE_MAX_ATTEMPTS=3

# --- Analytics ---
ANALYTICS_PARTITION_RETENTION_DAYS=30
ANALYTICS_PARTITION_AHEAD_MONTHS=2
AUDIT_BUFFER_SIZE=1000
AUDIT_FLUSH_INTERVAL_SECONDS=5
```

---

## 12. Docker Compose (финальный)

```yaml
version: "3.9"

x-python-base: &python-base
  build:
    context: .
    dockerfile: services/${SERVICE}/Dockerfile
  restart: unless-stopped
  env_file: .env

services:
  postgres:
    image: postgres:16-alpine
    command: >
      postgres -c shared_buffers=160MB -c work_mem=4MB
               -c max_connections=60 -c effective_cache_size=512MB
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    volumes:
      - pg_data:/var/lib/postgresql/data
      - ./infra/postgres/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    mem_limit: 350m
    cpus: 0.5

  kafka:
    image: bitnami/kafka:3.7
    environment:
      KAFKA_CFG_NODE_ID: 1
      KAFKA_CFG_PROCESS_ROLES: broker,controller
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_NUM_PARTITIONS: 3
      KAFKA_CFG_DEFAULT_REPLICATION_FACTOR: 1
      KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_CFG_LOG_RETENTION_HOURS: 24
      KAFKA_CFG_LOG_SEGMENT_BYTES: 104857600
      KAFKA_HEAP_OPTS: "-Xmx512m -Xms256m"
    volumes: [kafka_data:/bitnami/kafka]
    mem_limit: 600m
    cpus: 0.4

  django:
    <<: *python-base
    environment:
      SERVICE: django
    command: uvicorn config.asgi:application --host 0.0.0.0 --port 8000 --workers 1 --loop uvloop
    volumes: [uploads:/data/uploads]
    ports: ["8080:8000"]
    depends_on: [postgres, kafka]
    mem_limit: 350m
    cpus: 0.25

  parser:
    <<: *python-base
    environment:
      SERVICE: parser
    command: python -m parser
    volumes: [uploads:/data/uploads]
    depends_on: [postgres, kafka]
    mem_limit: 200m
    cpus: 0.2

  orchestrator:
    <<: *python-base
    environment:
      SERVICE: orchestrator
    command: python -m orchestrator
    depends_on: [postgres, kafka]
    mem_limit: 150m
    cpus: 0.15

  audit:
    <<: *python-base
    environment:
      SERVICE: audit
    command: python -m audit
    depends_on: [postgres, kafka]
    mem_limit: 150m
    cpus: 0.15

volumes:
  pg_data: {}
  kafka_data: {}
  uploads: {}
```

**Итог по бюджету:** `350 + 600 + 350 + 200 + 150 + 150 = 1800 MB` на контейнеры + ~350 MB OS = **~2.15 GB**. Запас **~1.85 GB**.

`shared_buffers` увеличен с 128 MB до 160 MB по сравнению с v1.0, потому что `postgres` теперь обслуживает и `analytics`-схему. Это компенсирует отсутствие отдельного ClickHouse: аналитические запросы работают в тех же `shared_buffers`, но на 300k строк этого достаточно.

---

## 13. Нефункциональные требования

### 13.1. Идемпотентность

| Уровень | Механизм |
|---|---|
| Файл | `batch_id` (UUID) при загрузке; повторная загрузка = новый batch, дублей во Flexbe нет |
| Событие Kafka | Inbox-таблица `processed_events` в каждой схеме; `INSERT ... ON CONFLICT DO NOTHING` + проверка `rowcount` |
| Товар | `product_sync_map (site_id, vendor_code) → flexbe_product_id`; при наличии id — `update` |
| Staging | `UNIQUE (batch_id, vendor_code)` |

### 13.2. Отказоустойчивость

- **Kafka consumer**: commit offset **после** коммита транзакции в PostgreSQL. Если упадёт между — событие переобработается, Inbox защитит.
- **Retry с idempotency**: `product_sync_map` читается в одной транзакции с обновлением `staging_products`.
- **Graceful shutdown**: `SIGTERM` → consumer.stop() → commit offsets → close DB pool.
- **OOM**: при `mem_limit` процесс получит `SIGKILL`; Docker `restart: unless-stopped` перезапустит. Offset не закоммичен → повторная обработка (безопасно благодаря Inbox).
- **Партиции `analytics`**: cron-джоб создаёт партиции на 2 месяца вперёд. Если джоб упал — `INSERT` в несуществующую партицию вернёт ошибку `no partition of relation ... found`. Audit Sink ловит её, ретраит с backoff и логирует CRITICAL. В README — инструкция по ручному созданию партиции.

### 13.3. Производительность (целевые)

| Метрика | Цель |
|---|---|
| Upload latency (202) | <500 ms |
| Парсинг 10k строк | <30 s |
| Sync 1k товаров (батчи по 50) | <2 min |
| Полный цикл 10k товаров | <5 min |
| Агрегат `sync_events_daily` (300k строк) | <50 ms |

### 13.4. Ограничения

- Один файл ≤50 MB.
- Один батч ≤100k строк.
- Параллельных батчей в работе ≤5 (семафор в Parser).

---

## 14. Тестирование

| Уровень | Инструмент | Что покрываем |
|---|---|---|
| Unit (parser/formats) | `pytest` + фикстуры | парсинг xlsx/json, валидация, edge cases |
| Unit (flexbe_client) | `respx` | маппинг ответов, 401/429/5xx, retry |
| Integration (DB) | `testcontainers[postgres]` | миграции, Inbox, `product_sync_map` upsert, **партиционирование analytics** |
| Integration (Kafka) | `testcontainers[kafka]` | publish → consume round-trip |
| E2E (smoke) | `docker compose up` + `httpx` | upload sample → poll status → COMPLETED |

`pytest-asyncio` для async-тестов. Быстрые тесты — `uv run pytest` (без контейнеров), интеграционные — `uv run pytest -m integration` (с Docker).

---

## 15. Roadmap реализации

### Этап 1 — Инфраструктура (2–3 дня)
- `docker-compose.yml` с postgres + kafka.
- `infra/postgres/init.sql` (`CREATE SCHEMA ingestion/parser/orchestrator/analytics`).
- uv workspace: root `pyproject.toml`, `shared/` с `kafka_schemas.py`.
- **Артефакт**: `docker compose up -d` поднимает инфру, `docker compose ps` показывает healthy.

### Этап 2 — Django + Admin (3–4 дня)
- Django-проект, модели `UploadBatch` / `StagingProduct`, миграции.
- Unfold в `INSTALLED_APPS`, `admin.py`.
- Async views `POST /api/uploads`, `GET /api/batches/{id}`.
- Kafka producer singleton + публикация `file.uploaded`.
- **Артефакт**: загрузка через `curl` → запись в БД → событие в Kafka.

### Этап 3 — Parser Worker (3–4 дня)
- Consumer `file.uploaded` + Inbox.
- Парсеры xlsx / json.
- Валидатор (Pydantic).
- `asyncpg.copy_records_to_table` в `staging_products`.
- Публикация `batch.parsed`.
- **Артефакт**: загрузка xlsx → через 10 сек staging заполнен, событие `batch.parsed` в Kafka.

### Этап 4 — Orchestrator + Flexbe (4–5 дней)
- `FlexbeClient` с respx-тестами.
- Consumer `batch.parsed`, батчи по 50.
- Логика sync + `product_sync_map` + Inbox.
- Retry через `tenacity`, DLQ `product.failed`.
- Публикация `batch.synced`.
- **Артефакт**: на staging-инстансе Flexbe (или respx-моке) товары появляются; повторный запуск не создаёт дублей.

### Этап 5 — Audit + Analytics (2–3 дня)
- Audit Sink с буфером (1000 событий / 5 сек).
- Alembic-миграция: `analytics.sync_events` с партиционированием + `VIEW`.
- `infra/postgres/partition_cron.sql` + инструкция в README.
- **Артефакт**: `SELECT * FROM analytics.sync_events_daily` показывает результаты.

### Этап 6 — Полировка и портфолио (2–3 дня)
- README: архитектура, запуск, скриншоты админки, примеры `curl`.
- **`docs/adr/001-analytics-storage.md`** — обоснование отказа от ClickHouse.
- `sample_data/` с тремя файлами.
- E2E smoke-тест.
- **Артефакт**: репозиторий готов к показу.

**Итого**: ~15–20 рабочих дней при 2–3 часах в день.

---

## 16. Открытые вопросы

1. **Flexbe price units** — рубли или копейки? Уточнить в доке Ecommerce API перед Этапом 4.
2. **Категории**: создавать автоматически или требовать `GET /categories`? MVP — маппить только существующие, отсутствующие писать в `error_message`.
3. **Вариации (SKU)**: MVP — один вариант на товар. Множественные — расширение после Этапа 6.
4. **Порог `FAILED` для батча**: >50% `FAILED_PERMANENT`.
5. **Секреты**: `.env` для пет-проекта допустим; в README — TODO на `django-environ` + Docker secrets.

---

## 17. Architecture Decision Record: аналитика без ClickHouse

Файл `docs/adr/001-analytics-storage.md`.

### Контекст

Нужна аналитика по событиям синхронизации: аудит (кто/что/когда), дашборд (успехи/ошибки по дням), retention 30 дней. Ожидаемый объём: 10 батчей/день × 1000 товаров = **10 000 событий/день**, **300 000 строк** за 30 дней, **3.6 млн** за год.

### Рассмотренные варианты

**1. ClickHouse**
- ➕ Колоночная БД, агрегаты по миллионам строк за миллисекунды. `MergeTree`, `TTL`, `LowCardinality` — «из коробки».
- ➖ +500 MB RAM (12% бюджета хоста с 4 GB).
- ➖ Отдельная СУБД: свои миграции, бэкапы, тюнинг памяти, обновления.
- ➖ На нашем объёме (300k строк) не даёт преимуществ перед PostgreSQL.
- ➖ Отдельный драйвер (`clickhouse-connect`), отдельная логика батчинга.

**2. PostgreSQL схема `analytics` с партиционированием**
- ➕ Одна СУБД — стандартные миграции (Alembic), бэкапы (`pg_dump`), инструменты.
- ➕ `PARTITION BY RANGE` по месяцам + retention через `DROP PARTITION` — O(1), без bloat.
- ➕ Индексы `(site_id, created_at, event_type)` дают агрегаты за 10–20 ms на нашем объёме.
- ➕ Partition pruning: запросы с `WHERE created_at >= ...` читают только нужные месяцы.
- ➖ Тяжёлые агрегаты по году (3.6 млн строк) могут конкурировать с OLTP за `shared_buffers`. На нашем объёме — не проблема, но при росте потребует `work_mem`-тюнинга или выноса на реплику.

**3. Без аудита вообще** (писать события только в логи)
- ➖ Теряется возможность исторических запросов, дашбордов, разбора инцидентов.

### Решение

**PostgreSQL схема `analytics`.** Причины:
1. Объём данных на 2–3 порядка ниже «зоны комфорта» ClickHouse.
2. Ресурсы хоста (2 CPU / 4 GB) — дефицитные; 500 MB RAM важнее, чем гипотетический выигрыш на агрегатах.
3. Операционная простота: одна СУБД, одни миграции, одни бэкапы.
4. Сохраняется архитектурный паттерн OLTP/OLAP: `analytics` append-only, партиционированная, отдельная от `ingestion`/`orchestrator`.

### Условия пересмотра

Мигрировать на ClickHouse (или TimescaleDB), если выполнится **любое** из:
- Объём `analytics.sync_events` превысит **50 млн строк**.
- p95 агрегатных запросов дашборда превысит **1 секунду**.
- Появится потребность в real-time-агрегатах с секундной гранулярностью по миллионам событий в час.
- Хост будет масштабирован до ≥8 GB RAM (тогда 500 MB на ClickHouse перестанут быть проблемой).

При пересмотре **схема Audit Sink не меняется**: консьюмер Kafka, буфер, батчи — тот же код. Меняется только `pg_writer.py` → `ch_writer.py`, и добавляется контейнер ClickHouse в Compose.

### Последствия

- Партиции обслуживаются cron-джобом (создание на 2 месяца вперёд, удаление старше 30 дней).
- В README — раздел «Почему не ClickHouse» с этой выжимкой.
- Тесты `testcontainers[postgres]` покрывают создание партиций и запросы к `sync_events_daily`.

---

## 18. Дисклеймер и брендинг

Проект **неофициальный**. Имя «Flexbe» используется в номинативном контексте (совместимость с Flexbe Ecommerce API) и не подразумевает affiliation с Flexbe Inc.

В корневом `README.md` первым абзацем:

> *This is an unofficial, community-driven project. It is not affiliated with, endorsed by, or sponsored by Flexbe Inc. "Flexbe" is a trademark of its respective owner.*

Рекомендации:
- Не использовать логотип Flexbe в оформлении репозитория.
- Не публиковать пакет на PyPI/Docker Hub под именем `flexbe` (только `flexbe-client`, `flexbe-sync-gateway` и т.п.).
- Название репозитория на GitHub: `flexbe-sync-gateway`.

---

## 19. Репозиторий

**Монорепозиторий** (один репозиторий на GitHub).

Обоснование:
- 4 сервиса разделяют общий пакет `shared` (Kafka-схемы, настройки) — прямой импорт, атомарные изменения.
- Один `git clone`, один `uv sync`, один `docker compose up -d` — простота запуска для того, кто смотрит портфолио.
- CI с `paths`-фильтрами собирает только изменённые сервисы.

Для полирепо потребовалось бы публиковать `shared` как версионированный пакет и держать 4+ независимых pipeline — избыточно для пет-проекта данного масштаба.

---

**Конец спецификации.**