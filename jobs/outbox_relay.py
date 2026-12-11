import asyncio

import asyncpg
from aiokafka import AIOKafkaProducer

from jobs.runtime import brokers, pause, run


async def publish_one(connection: asyncpg.Connection, producer: AIOKafkaProducer) -> bool:
    async with connection.transaction():
        event = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload FROM outbox
            WHERE published_at IS NULL
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
            """
        )
        if event is None:
            return False
        await producer.send_and_wait(
            event["topic"], key=event["key"].encode(), value=event["payload"].encode()
        )
        await connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", event["event_id"]
        )
    return True


async def relay(pool: asyncpg.Pool, stop: asyncio.Event) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=brokers(), enable_idempotence=True)
    try:
        await producer.start()
        while not stop.is_set():
            async with pool.acquire() as connection:
                published = await publish_one(connection, producer)
            if not published:
                await pause(stop, 0.5)
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(run(relay))
