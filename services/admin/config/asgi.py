"""ASGI entrypoint with a lifespan wrapper for the Kafka producer.

``uvicorn`` sends ``lifespan.startup``/``lifespan.shutdown`` messages. Django
itself ignores them, so we start/stop the shared producer here. Producer
startup is tolerant: if Kafka is not reachable the HTTP service still boots
and uploads return ``503`` until the broker is back.
"""

from __future__ import annotations

import os

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django
from django.core.asgi import get_asgi_application

django.setup()

from ingestion.kafka import get_publisher  # noqa: E402
from shared.logging import configure_logging, get_logger  # noqa: E402

configure_logging(service="admin")
log = get_logger(__name__)

django_app = get_asgi_application()
publisher = get_publisher()


async def application(scope, receive, send):  # type: ignore[no-untyped-def]
    """ASGI app: handles lifespan, delegates everything else to Django."""
    if scope["type"] != "lifespan":
        await django_app(scope, receive, send)
        return

    while True:
        message = await receive()
        if message["type"] == "lifespan.startup":
            try:
                await publisher.start()
            except Exception as exc:  # noqa: BLE001 - service must still boot
                log.warning("kafka.producer_start_failed", error=str(exc))
            await send({"type": "lifespan.startup.complete"})
        elif message["type"] == "lifespan.shutdown":
            await publisher.stop()
            await send({"type": "lifespan.shutdown.complete"})
            return
