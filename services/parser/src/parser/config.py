"""Parser worker settings (SPEC §11)."""

from __future__ import annotations

from shared.config import BaseServiceSettings


class ParserSettings(BaseServiceSettings):
    service_name: str = "parser"
    kafka_consumer_group: str = "parser-worker"
    uploads_root: str = "/data/uploads"
    # One batch may contain at most this many data rows (SPEC §13.4).
    parser_max_rows: int = 100_000
    # COPY is executed in chunks to keep RSS bounded on a 200 MB container.
    parser_chunk_size: int = 5_000
