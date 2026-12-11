import asyncio
import json
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import asyncpg
import pytest

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_one
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService

pytestmark = pytest.mark.anyio


@pytest.fixture
async def event(catalog, item_id):
    item = await item_id(False, 0)
    task = await catalog.fetchval(
        "INSERT INTO moderation_results(item_id) VALUES ($1) RETURNING id", item
    )
    body = {"event_id": str(uuid4()), "task_id": task, "item_id": item}
    record = SimpleNamespace(
        topic=worker.TOPIC,
        partition=1,
        offset=123,
        key=str(item).encode(),
        value=json.dumps(body).encode(),
    )
    return body, record


@pytest.fixture
def pool(catalog):
    return Mock(acquire=lambda timeout: nullcontext(catalog))


async def task_state(connection, task_id):
    return await connection.fetchrow(
        """SELECT status, is_violation, processed_at, error_message
           FROM moderation_results WHERE id = $1""",
        task_id,
    )


@pytest.mark.integration
async def test_repeated_delivery_predicts_once(catalog, pool, event):
    body, record = event
    service = Mock(wraps=ModerationService(PredictionRepository()))
    producer = AsyncMock()
    await worker.handle_with_retry(pool, producer, record, service)
    initial = await task_state(catalog, body["task_id"])
    assert initial["status"] == "completed" and initial["is_violation"] is True
    assert initial["processed_at"] is not None
    await worker.handle_with_retry(pool, producer, record, service)
    assert await task_state(catalog, body["task_id"]) == initial
    service.predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
async def test_transient_error_recovers(catalog, pool, event, monkeypatch):
    body, record = event
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    monkeypatch.setattr(worker.random, "uniform", lambda low, high: 0)
    service, producer = Mock(), AsyncMock()
    service.predict.side_effect = [
        worker.TemporaryModerationError("busy"),
        worker.TemporaryModerationError("still busy"),
        False,
    ]
    await worker.handle_with_retry(pool, producer, record, service)
    state = await task_state(catalog, body["task_id"])
    assert state["status"] == "completed" and state["is_violation"] is False
    assert service.predict.call_count == 3
    assert sleep.await_args_list == [call(0.25), call(0.5)]
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
async def test_exhausted_error_goes_to_dlq_once(catalog, pool, event, monkeypatch):
    body, record = event
    backoff = Mock(return_value=0)
    monkeypatch.setattr(worker, "backoff_delay", backoff)
    service, producer = Mock(), AsyncMock()
    service.predict.side_effect = worker.TemporaryModerationError("busy")
    await worker.handle_with_retry(pool, producer, record, service)
    await worker.handle_with_retry(pool, producer, record, service)
    state = await task_state(catalog, body["task_id"])
    assert state["status"] == "failed" and state["error_message"] == "busy"
    assert state["processed_at"] is not None
    assert service.predict.call_count == worker.MAX_ATTEMPTS
    assert [call.args[0] for call in backoff.call_args_list] == [1, 2]
    producer.send_and_wait.assert_awaited_once()
    call = producer.send_and_wait.await_args
    assert call.args == (worker.TOPIC + ".dlq",)
    assert call.kwargs["key"] == record.key
    error = json.loads(call.kwargs["value"])
    assert error["original_message"] == body
    assert error["attempts"] == 3 and error["error_type"] == "TemporaryModerationError"
    assert (error["topic"], error["partition"], error["offset"]) == (worker.TOPIC, 1, 123)


@pytest.mark.integration
async def test_permanent_error_skips_retries(catalog, pool, event):
    body, record = event
    await catalog.execute("DELETE FROM items WHERE id = $1", body["item_id"])
    service, producer = Mock(), AsyncMock()
    await worker.handle_with_retry(pool, producer, record, service)
    assert (await task_state(catalog, body["task_id"]))["status"] == "failed"
    error = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert error["attempts"] == 1 and error["error_type"] == "PermanentModerationError"
    service.predict.assert_not_called()


@pytest.mark.integration
async def test_failed_dlq_publish_leaves_message_retryable(catalog, pool, event):
    body, record = event
    service, producer = Mock(), AsyncMock()
    service.predict.side_effect = worker.PermanentModerationError("invalid input")
    producer.send_and_wait.side_effect = OSError("broker unavailable")
    with pytest.raises(OSError):
        await worker.handle_with_retry(pool, producer, record, service)
    assert (await task_state(catalog, body["task_id"]))["status"] == "pending"
    assert not await catalog.fetchval(
        "SELECT EXISTS(SELECT FROM processed_events WHERE event_id=$1)", body["event_id"]
    )


@pytest.mark.integration
async def test_relay_marks_published_after_ack(catalog):
    # Изолируем очередь, чтобы тест не захватил событие работающего сервиса.
    await catalog.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP"
    )
    event_id = uuid4()
    await catalog.execute(
        """INSERT INTO outbox (event_id, topic, key, payload)
           VALUES ($1, 'moderation.requests', '42', '{"item_id":42}')""",
        event_id,
    )
    producer = AsyncMock()
    producer.send_and_wait.side_effect = OSError("broker unavailable")
    with pytest.raises(OSError):
        await publish_one(catalog, producer)
    assert await catalog.fetchval("SELECT published_at FROM outbox") is None
    producer.send_and_wait.side_effect = None
    assert await publish_one(catalog, producer)
    assert await catalog.fetchval("SELECT published_at FROM outbox") is not None
    assert not await publish_one(catalog, producer)
    call = producer.send_and_wait.await_args
    assert call.args == ("moderation.requests",)
    assert call.kwargs["key"] == b"42" and json.loads(call.kwargs["value"]) == {"item_id": 42}


@pytest.mark.integration
@pytest.mark.parametrize("cause", [TimeoutError(), asyncpg.PostgresConnectionError("offline")])
async def test_storage_errors_are_retried(catalog, pool, event, monkeypatch, cause):
    body, record = event
    monkeypatch.setattr(worker, "backoff_delay", lambda attempt: 0)
    service, producer = Mock(), AsyncMock()
    service.predict.return_value = True
    pool.acquire = Mock(side_effect=[cause, nullcontext(catalog)])
    await worker.handle_with_retry(pool, producer, record, service)
    assert (await task_state(catalog, body["task_id"]))["status"] == "completed"
    assert pool.acquire.call_count == 2


@pytest.mark.parametrize(("attempt", "expected"), [(1, 0.30), (2, 0.55), (5, 4.05), (6, 4.05)])
def test_backoff_is_capped_with_additive_jitter(monkeypatch, attempt, expected):
    jitter = Mock(return_value=0.05)
    monkeypatch.setattr(worker.random, "uniform", jitter)
    assert worker.backoff_delay(attempt) == expected
    jitter.assert_called_once_with(0, 0.1)


@pytest.mark.integration
async def test_invalid_payload_is_permanent(event):
    _, record = event
    record.value = b"bad json"
    producer = AsyncMock()
    await worker.handle_with_retry(None, producer, record, Mock())
    details = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert details["error_type"] == "PermanentModerationError"
    assert details["attempts"] == 1


@pytest.mark.integration
@pytest.mark.parametrize("deleted", [False, True])
async def test_mismatched_item_does_not_change_task(catalog, pool, event, item_id, deleted):
    body, record = event
    if deleted:
        await catalog.execute("DELETE FROM items WHERE id = $1", body["item_id"])
    body["item_id"] = await item_id(True, 1)
    record.value = json.dumps(body).encode()
    producer, service = AsyncMock(), Mock()
    await worker.handle_with_retry(pool, producer, record, service)
    service.predict.assert_not_called()
    producer.send_and_wait.assert_awaited_once()
    assert (await task_state(catalog, body["task_id"]))["status"] == "pending"


async def test_consumer_finishes_inflight_before_shutdown(monkeypatch):
    partition = worker.TopicPartition(worker.TOPIC, 2)
    record = SimpleNamespace(topic=partition.topic, partition=partition.partition, offset=19)
    consumer, producer = AsyncMock(), AsyncMock()
    consumer.getmany.return_value = {partition: [record]}
    make_consumer = Mock(return_value=consumer)
    monkeypatch.setattr(worker, "AIOKafkaConsumer", make_consumer)
    monkeypatch.setattr(worker, "AIOKafkaProducer", Mock(return_value=producer))
    stop = asyncio.Event()
    entered, finish = asyncio.Event(), asyncio.Event()

    async def process(pool, sender, current, service):
        assert current is record and sender is producer
        entered.set()
        await finish.wait()

    monkeypatch.setattr(worker, "handle_with_retry", process)
    async with asyncio.timeout(3):
        task = asyncio.create_task(worker.consume(None, stop))
        await entered.wait()
        stop.set()
        consumer.commit.assert_not_awaited()
        consumer.stop.assert_not_awaited()
        finish.set()
        await task
    assert make_consumer.call_args.kwargs["enable_auto_commit"] is False
    assert make_consumer.call_args.kwargs["group_id"] == "moderation-worker"
    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({partition: 20})
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()
