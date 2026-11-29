"""Audit sink settings (SPEC §11, §13.2)."""

from __future__ import annotations

from shared.config import BaseServiceSettings


class AuditSettings(BaseServiceSettings):
    service_name: str = "audit"
    kafka_consumer_group: str = "audit-worker"
    audit_buffer_size: int = 1000
    audit_flush_interval_seconds: float = 5.0
    analytics_partition_retention_days: int = 30
    analytics_partition_ahead_months: int = 2
