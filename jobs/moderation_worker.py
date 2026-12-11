import asyncio
import base64
import json
import logging
import random
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from pydantic import BaseModel, Field, ValidationError

from jobs.runtime import brokers, run
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService

TOPIC = "moderation.requests"
MAX_ATTEMPTS = 3
logger = logging.getLogger(__name__)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class ModerationRequest(BaseModel):
    event_id: UUID
    task_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    item_id: int = Field(strict=True, gt=0, le=2**63 - 1)


def backoff_delay(attempt: int) -> float:
    return min(0.25 * 2 ** (attempt - 1), 4.0) + random.uniform(0, 0.1)


async def dead_letter(record: ConsumerRecord, producer, error: Exception, attempts: int) -> None:
    try:
        original = json.loads(record.value)
    except (ValueError, TypeError):
        original = {"base64": base64.b64encode(record.value or b"").decode()}
    details = {
        "original_message": original,
        "error_type": type(error).__name__,
        "error_text": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(UTC).isoformat(),
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
    }
    await producer.send_and_wait(
        TOPIC + ".dlq", key=record.key, value=json.dumps(details, ensure_ascii=False).encode()
    )


async def claim_pending(connection, request: ModerationRequest) -> bool:
    claimed = await connection.fetchval(
        """INSERT INTO processed_events (event_id) VALUES ($1)
           ON CONFLICT DO NOTHING RETURNING event_id""",
        request.event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate event %s", request.event_id)
        return False

    task = await connection.fetchrow(
        "SELECT item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE",
        request.task_id,
    )
    if task is None or task["item_id"] not in (None, request.item_id):
        raise PermanentModerationError("Unknown task/item pair")
    if task["item_id"] is None and await connection.fetchval(
        "SELECT EXISTS(SELECT FROM items WHERE id = $1)", request.item_id
    ):
        raise PermanentModerationError("Task belongs to a deleted item")
    return task["status"] == "pending"


async def moderate(pool, request: ModerationRequest, service) -> None:
    try:
        async with pool.acquire(timeout=5) as connection, connection.transaction():
            if not await claim_pending(connection, request):
                return
            item = await ItemRepository(connection).for_prediction(request.item_id)
            if item is None:
                raise PermanentModerationError(f"Item {request.item_id} was deleted")
            result = await asyncio.to_thread(service.predict, item)
            await connection.execute(
                """UPDATE moderation_results
                   SET status = 'completed', is_violation = $2, processed_at = now()
                   WHERE id = $1""",
                request.task_id,
                result,
            )
    except (TimeoutError, ConnectionError, asyncpg.PostgresConnectionError) as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def fail_record(pool, producer, record, request, error: Exception, attempts: int) -> None:
    async with pool.acquire(timeout=5) as connection, connection.transaction():
        try:
            pending = await claim_pending(connection, request)
        except PermanentModerationError:
            # There is no matching task to update; preserve the rejected event in the DLQ.
            await dead_letter(record, producer, error, attempts)
            return
        if not pending:
            return
        await connection.execute(
            """UPDATE moderation_results
               SET status = 'failed', error_message = $2, processed_at = now()
               WHERE id = $1""",
            request.task_id,
            str(error),
        )
        await dead_letter(record, producer, error, attempts)


async def handle_with_retry(pool, producer, record: ConsumerRecord, service) -> None:
    try:
        request = ModerationRequest.model_validate_json(record.value or b"")
    except ValidationError as error:
        await dead_letter(record, producer, PermanentModerationError(str(error)), 1)
        return

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await moderate(pool, request, service)
        except (TemporaryModerationError, PermanentModerationError) as error:
            if isinstance(error, TemporaryModerationError) and attempt < MAX_ATTEMPTS:
                logger.warning("Task %s: transient error on attempt %s", request.task_id, attempt)
                await asyncio.sleep(backoff_delay(attempt))
                continue
            await fail_record(pool, producer, record, request, error, attempt)
        return


async def consume(pool: asyncpg.Pool, stop: asyncio.Event) -> None:
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=brokers(),
        group_id="moderation-worker",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(bootstrap_servers=brokers(), enable_idempotence=True)
    try:
        await producer.start()
        await consumer.start()
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=500, max_records=1)
            for records in batches.values():
                for record in records:
                    service = ModerationService(PredictionRepository())
                    await handle_with_retry(pool, producer, record, service)
                    partition = TopicPartition(record.topic, record.partition)
                    await consumer.commit({partition: record.offset + 1})
    finally:
        try:
            await consumer.stop()
        finally:
            await producer.stop()


if __name__ == "__main__":
    asyncio.run(run(consume))
