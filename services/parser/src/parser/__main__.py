"""``python -m parser`` entrypoint: wiring and graceful shutdown."""

from __future__ import annotations

import asyncio
import signal
import sys

import asyncpg
from shared.logging import configure_logging, get_logger
from shared.messaging import EventPublisher, KafkaUnavailable

from parser.config import ParserSettings
from parser.consumer import ParserConsumer
from parser.writer import BatchWriter

log = get_logger(__name__)


async def run() -> int:
    settings = ParserSettings()
    configure_logging(service=settings.service_name, level=settings.log_level)

    pool = await asyncpg.create_pool(
        settings.postgres.dsn,
        min_size=1,
        max_size=4,
        command_timeout=120,
        server_settings={"search_path": "parser,public"},
    )
    publisher = EventPublisher(settings.kafka, client_id="parser")
    writer = BatchWriter(pool, chunk_size=settings.parser_chunk_size)
    consumer = ParserConsumer(settings, writer, publisher)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await publisher.start()
    await consumer.start()
    log.info("parser.started")

    consumer_task = asyncio.create_task(consumer.run(), name="parser-consumer")
    stop_task = asyncio.create_task(stop.wait(), name="parser-stop")
    exit_code = 0
    try:
        done, _ = await asyncio.wait(
            {consumer_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if consumer_task in done:
            exc = consumer_task.exception()
            if exc is not None:
                raise exc
    except KafkaUnavailable as exc:
        log.critical("kafka.unavailable", error=str(exc))
        exit_code = 1
    finally:
        stop_task.cancel()
        consumer_task.cancel()
        await asyncio.gather(consumer_task, stop_task, return_exceptions=True)
        await consumer.stop()
        await publisher.stop()
        await pool.close()
        log.info("parser.stopped")
    return exit_code


def main() -> None:
    sys.exit(asyncio.run(run()))


if __name__ == "__main__":
    main()
