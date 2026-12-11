from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from database import get_results
from repositories.cache import PredictionCache
from repositories.results import ResultRepository
from repositories.tasks import ModerationResult

pytestmark = pytest.mark.anyio


@pytest.fixture
def cache():
    return AsyncMock(spec=PredictionCache)


@pytest.mark.parametrize("value", [True, False])
async def test_item_hit_skips_sql_and_model(cache, value):
    cache.get_item.return_value = value
    pool, model = Mock(), Mock()
    assert await ResultRepository(pool, cache).predict(5, model) is value
    cache.get_item.assert_awaited_once_with(5)
    pool.acquire.assert_not_called()
    model.predict.assert_not_called()
    cache.set_item.assert_not_awaited()


async def test_task_hit_skips_sql(cache):
    result = ModerationResult(task_id=9, status="completed", is_violation=False, error_message=None)
    cache.get_task.return_value = result
    pool = Mock()
    assert await ResultRepository(pool, cache).get_task(9) == result
    cache.get_task.assert_awaited_once_with(9)
    pool.acquire.assert_not_called()
    cache.set_task.assert_not_awaited()


@pytest.fixture
def sql():
    conn = Mock()
    conn.fetchrow = AsyncMock()

    @asynccontextmanager
    async def transaction(*args, **kwargs):
        yield

    @asynccontextmanager
    async def acquire(*args, **kwargs):
        yield conn

    conn.transaction = transaction
    return Mock(acquire=acquire), conn


@pytest.mark.parametrize("exists", [False, True])
async def test_item_cache_miss(cache, sql, item, exists):
    pool, conn = sql
    cache.get_item.return_value = None
    conn.fetchrow.return_value = item.model_dump() if exists else None
    model = Mock()
    model.predict.return_value = False
    result = await ResultRepository(pool, cache).predict(item.item_id, model)
    conn.fetchrow.assert_awaited_once()
    if exists:
        assert result is False
        model.predict.assert_called_once_with(item)
        cache.set_item.assert_awaited_once_with(item.item_id, False)
    else:
        assert result is None
        model.predict.assert_not_called()
        cache.set_item.assert_not_awaited()


@pytest.mark.parametrize("status", ["pending", "completed", "failed"])
async def test_task_cache_miss(cache, sql, status):
    cache.get_task.return_value = None
    pool, conn = sql
    row = {
        "task_id": 13,
        "status": status,
        "is_violation": True if status == "completed" else None,
        "error_message": "deleted" if status == "failed" else None,
    }
    conn.fetchrow.return_value = row
    result = await ResultRepository(pool, cache).get_task(13)
    assert result == ModerationResult(**row)
    conn.fetchrow.assert_awaited_once()
    if status == "pending":
        cache.set_task.assert_not_awaited()
    else:
        cache.set_task.assert_awaited_once_with(result)


@pytest.mark.parametrize("value", [None, "", "one", "1.5", "0", "-1", str(2**63)])
def test_close_rejects_invalid_id(client, app, value):
    repository = AsyncMock(spec=ResultRepository)
    app.dependency_overrides[get_results] = lambda: repository
    params = {} if value is None else {"item_id": value}
    assert client.post("/close", params=params).status_code == 400
    repository.close.assert_not_awaited()
