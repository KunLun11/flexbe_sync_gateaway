# Kafka-топики

Создаются автоматически одноразовым сервисом `kafka-init`
(`infra/kafka/create_topics.sh`). Автосоздание топиков в брокере отключено,
партиции и retention заданы явно.

| Топик | Партиции | Ключ | Retention | Продюсер |
|---|---|---|---|---|
| `file.uploaded` | 3 | `batch_id` | 7 дней | admin |
| `batch.parsed` | 3 | `batch_id` | 7 дней | parser |
| `batch.synced` | 3 | `batch_id` | 7 дней | orchestrator |
| `product.failed` | 3 | `vendor_code` | 30 дней | orchestrator |
| `file.uploaded.dlq` | 1 | `batch_id` | 30 дней | parser |
| `batch.parsed.dlq` | 1 | `batch_id` | 30 дней | orchestrator |

## Конверт

Все основные события используют одну оболочку (`shared/kafka_schemas.py`):

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "file.uploaded",
  "occurred_at": "2026-11-28T12:00:00.000Z",
  "version": 1
}
```

* `event_id` генерируется продюсером и используется в Inbox.
* `occurred_at` — UTC с миллисекундной точностью.
* `version` проверяется консьюмером; при несовпадении событие уходит в DLQ
  (или логируется и пропускается, если DLQ не предусмотрен).

## Сообщения

### file.uploaded

```json
{
  "event_id": "550e8400-...",
  "event_type": "file.uploaded",
  "occurred_at": "2026-11-28T12:00:00.000Z",
  "version": 1,
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "source_format": "xlsx",
  "storage_path": "uploads/2026/11/3a1b2c3d-products.xlsx"
}
```

### batch.parsed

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

### batch.synced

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

### product.failed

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
  "error_message": "name is too long",
  "attempts": 3
}
```

## DLQ

* `file.uploaded.dlq` — невалидный конверт, отсутствующий файл, ошибка формата,
  превышение лимита строк, отсутствующий батч.
* `batch.parsed.dlq` — невалидный конверт `batch.parsed`.

DLQ-сообщение содержит исходный конверт и поля `error_code`, `error_message`,
`traceback` (или `raw` для ошибок схемы). Offset исходного события коммитится:
повторная обработка не зацикливается. Разбор — вручную.

## Полезные команды

```bash
# список и параметры
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic file.uploaded

# читать события
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic file.uploaded --from-beginning --max-messages 1

# пересоздать (идемпотентно)
make topics
```
