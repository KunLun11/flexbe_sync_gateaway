# Архитектура

Документ фиксирует потоки данных, границы сервисов и инварианты, которые нельзя
нарушать при доработках. Спецификация — `SPEC.md`, план этапов — `DEVELOPMENT_PLAN.md`.

## 1. Компоненты

```mermaid
flowchart LR
    U[Пользователь / curl] -->|multipart| A[admin<br/>Django + Unfold]
    A -->|file.uploaded| K[(Kafka)]
    K -->|file.uploaded| P[parser]
    P -->|batch.parsed| K
    P -->|staging COPY| PG[(PostgreSQL)]
    K -->|batch.parsed| O[orchestrator]
    O -->|httpx / mock| F[Flexbe API]
    O -->|batch.synced<br/>product.failed| K
    O -->|statuses, product_sync_map| PG
    K -->|все события| AU[audit]
    AU -->|COPY| PG
```

| Сервис | Роль | Схема-владелец | Миграции |
|---|---|---|---|
| `admin` | приём файлов, JSON API, админка | `ingestion` | Django migrations |
| `parser` | XLSX/JSON → валидация → staging | `parser` | Alembic |
| `orchestrator` | staging → Flexbe, идемпотентность | `orchestrator` | Alembic |
| `audit` | все события → партиционированный журнал | `analytics` | Alembic |

`shared` — общий пакет: Pydantic-схемы событий, настройки, JSON-логи, Kafka-продюсер.

## 2. Поток батча

```mermaid
sequenceDiagram
    participant U as Client
    participant A as admin
    participant K as Kafka
    participant P as parser
    participant O as orchestrator
    participant DB as PostgreSQL
    participant F as Flexbe

    U->>A: POST /api/uploads
    A->>DB: INSERT ingestion.upload_batches (UPLOADED)
    A->>K: file.uploaded
    A-->>U: 202 {batch_id, status_url}
    K->>P: file.uploaded
    P->>DB: status=PARSING
    P->>P: parse + validate (stream)
    P->>DB: COPY staging_products, status=PARSED (tx)
    P->>K: batch.parsed
    K->>O: batch.parsed
    O->>DB: status=SYNCING
    loop порции по ORCH_BATCH_SIZE (50)
        O->>DB: SELECT staging PENDING + product_sync_map
        O->>F: POST batch (create/update)
        O->>DB: staging statuses, sync map, attempts (tx)
    end
    O->>DB: status=COMPLETED/FAILED, counters (tx + Inbox)
    O->>K: batch.synced (+ product.failed)
    K->>AU: все события
    AU->>DB: COPY analytics.sync_events
```

## 3. Статусы батча

```mermaid
stateDiagram-v2
    [*] --> UPLOADED
    UPLOADED --> PARSING
    PARSING --> PARSED: успех
    PARSING --> PARSING_FAILED: ошибка файла
    PARSED --> SYNCING
    SYNCING --> COMPLETED: permanent ≤ порога
    SYNCING --> FAILED: permanent > порога
    COMPLETED --> SYNCING: retry failed
    FAILED --> SYNCING: retry failed
```

Порог задаётся `ORCH_FAILED_THRESHOLD` (по умолчанию 0.5 от валидных строк).
Некорректные строки фиксируются отдельно (`invalid_rows`) и не влияют на порог.

## 4. Модель данных

### `ingestion` (Django)

* `upload_batches` — батч, статус, счётчики строк и результатов синхронизации;
* `staging_products` — распарсенные строки, `raw_data JSONB`, статус, ошибки.

`storage_path` указывает на файл в общем volume `uploads`, который монтируется
в `admin` и `parser`.

Уникальность: `UNIQUE (batch_id, vendor_code)` действует **только для валидных**
строк (partial index). Некорректные строки сохраняются для разбора и могут иметь
пустой/повторяющийся артикул. Дубликаты внутри файла отсекает валидатор.

### `parser`

* `processed_events` — Inbox консьюмера `file.uploaded`.

### `orchestrator`

* `product_sync_map (site_id, vendor_code) → flexbe_product_id` — идемпотентность;
* `processed_events` — Inbox консьюмера `batch.parsed`;
* `sync_attempts` — журнал HTTP-попыток по товарам.

### `analytics`

* `sync_events` — append-only, `PARTITION BY RANGE (created_at)`, месячные партиции;
* `sync_events_daily` — VIEW для дашборда (без MATERIALIZED: объём мал).

Обслуживание партиций — `infra/postgres/partition_cron.sql` (`ensure_analytics_partitions`,
`drop_old_analytics_partitions`).

## 5. Инварианты

1. **Kafka — транспорт, PostgreSQL — истина.** Offset коммитится только после
   коммита транзакции в БД.
2. **At-least-once.** Inbox (`processed_events`) делает обработку идемпотентной.
3. **Идемпотентность товара.** Повторный sync читает `product_sync_map` и
   отправляет update вместо create.
4. **Транзакционность staging.** Строки батча удаляются и вставляются заново в
   одной транзакции — частично записанного батча не бывает.
5. **Некорректные строки не теряются.** Они попадают в `staging_products` с
   `status=FAILED_PERMANENT`, `error_code=invalid_row` и исходным `raw_data`.
6. **Один процесс на контейнер.** Консьюмеры обрабатывают сообщения
   последовательно: это упрощает коммит offset'ов и укладывается в 2 CPU.

## 6. Доступ к данным между сервисами

Спецификация требует «сервисы не читают таблицы друг друга», но при этом parser
пишет staging, а orchestrator обновляет статусы. Принятое компромиссное решение
и обоснование — `docs/adr/002-cross-service-data-access.md`:

* таблицы `ingestion` — стабильный контракт, а не внутренняя реализация;
* parser пишет только `staging_products` и счётчики батча;
* orchestrator обновляет только `staging_products.status/flexbe_product_id/
  attempt_count/error_*` и счётчики батча;
* каждая служба владеет собственной схемой миграций, никто не создаёт чужие таблицы.

## 7. Обработка ошибок

| Где | Ошибка | Поведение |
|---|---|---|
| admin | Kafka недоступна | файл и строка удаляются, `503` |
| parser | схема события | DLQ `file.uploaded.dlq`, offset коммитится |
| parser | файл/формат/лимит строк | `PARSING_FAILED`, DLQ, offset коммитится |
| orchestrator | 401/403 Flexbe | CRITICAL, консьюмер останавливается, offset не коммитится |
| orchestrator | 429 | `Retry-After`, повтор запроса |
| orchestrator | 5xx/сеть | 3 попытки exponential backoff, затем retry товаров |
| orchestrator | ошибка по товару | до `FLEXBE_MAX_ATTEMPTS`, затем `FAILED_PERMANENT` + `product.failed` |
| audit | нет партиции | создаёт партицию на лету, 3 повтора; offset не коммитится при провале |

## 8. Ресурсы

| Контейнер | CPU | RAM |
|---|---|---|
| postgres | 0.5 | 350 MB |
| kafka | 0.4 | 600 MB |
| admin | 0.25 | 350 MB |
| parser | 0.2 | 200 MB |
| orchestrator | 0.15 | 150 MB |
| audit | 0.15 | 150 MB |
| **Итого** | **1.65** | **1800 MB** |

`kafka-init` — одноразовый контейнер, завершается после создания топиков и не
входит в бюджет долгоживущих сервисов.
