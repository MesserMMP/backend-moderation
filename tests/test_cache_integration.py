import os
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from database import DEFAULT_REDIS_URL, get_results
from repositories.cache import PredictionCache
from repositories.results import ResultRepository
from repositories.tasks import ModerationResult

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.fixture
async def cache_store():
    prefix = f"test-moderation-{uuid4().hex}"
    async with Redis.from_url(os.getenv("REDIS_URL", DEFAULT_REDIS_URL)) as client:
        try:
            yield PredictionCache(client, prefix=prefix), client, prefix
        finally:
            keys = [key async for key in client.scan_iter(match=f"{prefix}*")]
            if keys:
                await client.delete(*keys)


async def test_redis_reads_expires_and_deletes(cache_store):
    cache, redis, prefix = cache_store
    task = ModerationResult(task_id=2, status="completed", is_violation=False, error_message=None)
    assert await cache.get_item(1) is None
    assert await cache.get_task(2) is None
    await cache.set_item(1, False)
    await cache.set_task(task)
    assert await cache.get_item(1) is False
    assert await cache.get_task(2) == task

    keys = [key async for key in redis.scan_iter(match=f"{prefix}*")]
    assert len(keys) == 2
    for key in keys:
        assert await redis.ttl(key) > 0
    await cache.set_item(3, True)
    await cache.delete(1, [2])
    assert await cache.get_item(1) is None
    assert await cache.get_task(2) is None
    assert await cache.get_item(3) is True


@pytest.fixture
async def cached_api(app, api, catalog, cache_store):
    # Фикстуры и обработчики видят одни и те же строки до отката транзакции.
    class Pool:
        @asynccontextmanager
        async def acquire(self, **kwargs):
            yield catalog

    repository = ResultRepository(Pool(), cache_store[0])
    app.dependency_overrides[get_results] = lambda: repository
    return api


async def test_close_removes_predictions_from_redis_and_postgres(
    cached_api, cache_store, catalog, item_id
):
    cache = cache_store[0]
    key = await item_id(False, 0)
    predict = await cached_api.post("/simple_predict", params={"item_id": key})
    assert predict.status_code == 200 and predict.json() is True
    assert await cache.get_item(key) is True

    queued = await cached_api.post("/async_predict", json={"item_id": key})
    task = queued.json()["task_id"]
    result_url = f"/moderation_result/{task}"
    assert (await cached_api.get(result_url)).json()["status"] == "pending"
    await catalog.execute(
        """
        UPDATE moderation_results
        SET status = 'completed', is_violation = true, processed_at = now()
        WHERE id = $1
    """,
        task,
    )
    assert (await cached_api.get(result_url)).json()["is_violation"] is True
    assert (await cache.get_task(task)).is_violation is True

    closed = await cached_api.post("/close", params={"item_id": key})
    assert closed.status_code == 204
    assert await catalog.fetchval("SELECT is_closed FROM items WHERE id = $1", key)
    assert not await catalog.fetchval(
        "SELECT EXISTS(SELECT FROM moderation_results WHERE id = $1)", task
    )
    assert await cache.get_item(key) is None
    assert await cache.get_task(task) is None
    assert (await cached_api.get(result_url)).status_code == 404
    assert (await cached_api.post("/simple_predict", params={"item_id": key})).status_code == 404
    assert (await cached_api.post("/async_predict", json={"item_id": key})).status_code == 404
    assert (await cached_api.post("/close", params={"item_id": key})).status_code == 204


async def test_close_unknown_item(cached_api, catalog):
    key = await catalog.fetchval("SELECT nextval(pg_get_serial_sequence('items', 'id'))")
    assert (await cached_api.post("/close", params={"item_id": key})).status_code == 404


async def test_failed_invalidation_rolls_back_close(
    cached_api, cache_store, catalog, item_id, monkeypatch
):
    item = await item_id(False, 2)
    task = (await cached_api.post("/async_predict", json={"item_id": item})).json()["task_id"]
    monkeypatch.setattr(cache_store[0], "delete", AsyncMock(side_effect=RedisConnectionError()))
    failed = await cached_api.post("/close", params={"item_id": item})
    assert failed.status_code == 503
    assert await catalog.fetchval("SELECT is_closed FROM items WHERE id = $1", item) is False
    assert (
        await catalog.fetchval("SELECT status FROM moderation_results WHERE id = $1", task)
        == "pending"
    )
