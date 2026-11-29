# HTTP API

Базовый URL локально: `http://localhost:8080`. Ответы — JSON, ошибки в едином
формате:

```json
{ "error": { "code": "batch_not_found", "message": "Батч не найден" } }
```

## POST /api/uploads

Загрузка фида (`multipart/form-data`).

| Поле | Обязательно | Описание |
|---|---|---|
| `file` | да | `.xlsx` или `.json`, до `MAX_UPLOAD_SIZE_MB` |
| `site_id` | да | положительное целое |
| `source_format` | нет | `xlsx` или `json`; по умолчанию — по расширению |

```bash
curl -F "site_id=12345" -F "file=@sample_data/products.xlsx" \
     http://localhost:8080/api/uploads
```

**202 Accepted**

```json
{
  "batch_id": "3a1b2c3d-...",
  "status": "UPLOADED",
  "status_url": "/api/batches/3a1b2c3d-..."
}
```

| Код | `code` | Когда |
|---|---|---|
| 400 | `missing_site_id`, `invalid_site_id`, `missing_file`, `invalid_source_format` | неверные поля |
| 413 | `payload_too_large` | файл больше лимита |
| 415 | `unsupported_media_type`, `format_mismatch` | расширение/MIME/формат |
| 503 | `kafka_unavailable` | событие не отправлено, батч откатан |

## GET /api/batches/{batch_id}

```bash
curl http://localhost:8080/api/batches/3a1b2c3d-...
```

```json
{
  "batch_id": "3a1b2c3d-...",
  "site_id": 12345,
  "source_format": "xlsx",
  "original_filename": "products.xlsx",
  "file_size_bytes": 11093,
  "status": "COMPLETED",
  "total_rows": 152,
  "valid_rows": 150,
  "invalid_rows": 2,
  "created_count": 150,
  "updated_count": 0,
  "failed_count": 0,
  "error_message": null,
  "created_at": "2026-11-29T12:00:00Z",
  "parsed_at": "2026-11-29T12:00:02Z",
  "completed_at": "2026-11-29T12:00:04Z",
  "status_url": "/api/batches/3a1b2c3d-...",
  "file_url": "/api/batches/3a1b2c3d-.../file"
}
```

`404 batch_not_found` для неизвестного id.

## GET /api/batches

Курсорная пагинация по `created_at DESC, id`.

| Параметр | Обязательно | Описание |
|---|---|---|
| `site_id` | да | фильтр по магазину |
| `limit` | нет | 1–100, по умолчанию 20 |
| `cursor` | нет | `next_cursor` из предыдущего ответа |

```bash
curl "http://localhost:8080/api/batches?site_id=12345&limit=20"
```

```json
{ "items": [ ... ], "next_cursor": "MjAyNi0xMS0yOVQxMjowMDowMFp8...", "limit": 20 }
```

`400 invalid_cursor` при повреждённом курсоре.

## POST /api/batches/{batch_id}/retry

Повторно ставит в очередь товары со статусом `FAILED` / `FAILED_PERMANENT`,
кроме строк, отклонённых валидатором (`invalid:`). Публикует `batch.parsed`.

```bash
curl -X POST http://localhost:8080/api/batches/3a1b2c3d-.../retry
```

```json
{ "batch_id": "3a1b2c3d-...", "requeued": 3 }
```

| Код | `code` | Когда |
|---|---|---|
| 409 | `batch_not_ready` | батч ещё `UPLOADED`/`PARSING` |
| 503 | `kafka_unavailable` | статусы сброшены, но событие не отправлено |

## GET /api/batches/{batch_id}/file

Скачивание исходного файла (`Content-Disposition: attachment`).

## GET /api/analytics/summary

Прокси к `analytics.sync_events_daily`.

| Параметр | Описание |
|---|---|
| `site_id` | фильтр |
| `from`, `to` | даты `YYYY-MM-DD` включительно |

```bash
curl "http://localhost:8080/api/analytics/summary?site_id=12345&from=2026-11-01"
```

```json
{
  "items": [
    {
      "site_id": 12345,
      "day": "2026-11-29",
      "event_type": "batch.synced",
      "status": null,
      "cnt": 1,
      "total_duration_ms": 2100,
      "avg_duration_ms": 2100
    }
  ],
  "count": 1
}
```

`501 analytics_not_ready`, пока схема `analytics` не создана.

## GET /healthz

```json
{ "status": "ok", "service": "admin" }
```

## Админка

`http://localhost:8080/admin/` — Unfold-тема.

* **Upload batches**: статус-бейдж, счётчики, inline staging-строки, действия
  «Retry failed products» и «Download source file».
* **Staging products**: фильтры по статусу/формату/site_id, поиск по артикулу,
  pretty-print `raw_data`, причина ошибки.
