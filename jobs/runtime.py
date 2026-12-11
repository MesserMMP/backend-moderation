import asyncio
import logging
import os
import signal
from collections.abc import Awaitable, Callable

import asyncpg
from aiokafka.errors import KafkaError

from database import DEFAULT_DSN

logger = logging.getLogger(__name__)


def brokers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


async def pause(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def run(job: Callable[[asyncpg.Pool, asyncio.Event], Awaitable[None]]) -> None:
    logging.basicConfig(level=logging.INFO)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    async with asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DSN), min_size=0, max_size=2, timeout=5
    ) as pool:
        while not stop.is_set():
            try:
                await job(pool, stop)
            except (KafkaError, OSError, TimeoutError, asyncpg.PostgresConnectionError):
                logger.exception("Connection lost; restarting job")
                await pause(stop, 2)
