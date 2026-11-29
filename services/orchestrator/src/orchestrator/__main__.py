"""``python -m orchestrator`` entrypoint."""

from __future__ import annotations

import asyncio
import signal
import sys

import asyncpg
from shared.logging import configure_logging, get_logger
from shared.messaging import EventPublisher, KafkaUnavailable

from orchestrator.categories_cache import CategoriesCache
from orchestrator.config import OrchestratorSettings
from orchestrator.consumer import OrchestratorConsumer
from orchestrator.flexbe_client import FlexbeAuthError, build_client
from orchestrator.sync import SyncEngine

log = get_logger(__name__)


async def run() -> int:
    settings = OrchestratorSettings()
    configure_logging(service=settings.service_name, level=settings.log_level)

    pool = await asyncpg.create_pool(
        settings.postgres.dsn,
        min_size=1,
        max_size=4,
        command_timeout=120,
        server_settings={"search_path": "orchestrator,public"},
    )
    publisher = EventPublisher(settings.kafka, client_id="orchestrator")
    client = build_client(settings)
    categories = CategoriesCache(client, ttl_seconds=settings.categories_ttl_seconds)
    engine = SyncEngine(pool, client, categories, publisher, settings)
    consumer = OrchestratorConsumer(settings, engine, publisher)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await publisher.start()
    await consumer.start()
    log.info("orchestrator.started", mock=settings.flexbe_mock)

    consumer_task = asyncio.create_task(consumer.run(), name="orch-consumer")
    stop_task = asyncio.create_task(stop.wait(), name="orch-stop")
    exit_code = 0
    try:
        done, _ = await asyncio.wait(
            {consumer_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if consumer_task in done:
            exc = consumer_task.exception()
            if exc is not None:
                raise exc
    except FlexbeAuthError as exc:
        log.critical("flexbe.auth_failed_consumer_stopped", error=str(exc))
        exit_code = 1
    except KafkaUnavailable as exc:
        log.critical("kafka.unavailable", error=str(exc))
        exit_code = 1
    finally:
        stop_task.cancel()
        consumer_task.cancel()
        await asyncio.gather(consumer_task, stop_task, return_exceptions=True)
        await consumer.stop()
        await publisher.stop()
        await client.aclose()
        await pool.close()
        log.info("orchestrator.stopped")
    return exit_code


def main() -> None:
    sys.exit(asyncio.run(run()))


if __name__ == "__main__":
    main()
