"""``python -m audit`` entrypoint."""

from __future__ import annotations

import asyncio
import signal
import sys

import asyncpg
from shared.logging import configure_logging, get_logger

from audit.config import AuditSettings
from audit.consumer import AuditConsumer
from audit.pg_writer import AuditWriter

log = get_logger(__name__)


async def run() -> int:
    settings = AuditSettings()
    configure_logging(service=settings.service_name, level=settings.log_level)

    pool = await asyncpg.create_pool(
        settings.postgres.dsn,
        min_size=1,
        max_size=3,
        command_timeout=120,
        server_settings={"search_path": "analytics,public"},
    )
    writer = AuditWriter(pool)
    consumer = AuditConsumer(settings, writer)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await consumer.start()
    log.info("audit.started")

    consumer_task = asyncio.create_task(consumer.run(), name="audit-consumer")
    stop_task = asyncio.create_task(stop.wait(), name="audit-stop")
    exit_code = 0
    try:
        done, _ = await asyncio.wait(
            {consumer_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if consumer_task in done:
            exc = consumer_task.exception()
            if exc is not None:
                raise exc
    except Exception as exc:  # noqa: BLE001
        log.critical("audit.stopped_with_error", error=str(exc))
        exit_code = 1
    finally:
        stop_task.cancel()
        consumer_task.cancel()
        await asyncio.gather(consumer_task, stop_task, return_exceptions=True)
        await consumer.stop()
        await pool.close()
        log.info("audit.stopped")
    return exit_code


def main() -> None:
    sys.exit(asyncio.run(run()))


if __name__ == "__main__":
    main()
