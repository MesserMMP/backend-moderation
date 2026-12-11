import json
from datetime import datetime

import asyncpg
import pytest

from repositories.tasks import TaskRepository

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_enqueue_creates_pending_task_and_event(api, item_id, catalog):
    key = await item_id(False, 0)
    response = await api.post("/async_predict", json={"item_id": key})
    assert response.status_code == 202
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}

    task = await catalog.fetchrow("SELECT * FROM moderation_results WHERE id = $1", task_id)
    assert task["item_id"] == key
    assert (task["status"], task["processed_at"]) == ("pending", None)
    events = await catalog.fetch("SELECT * FROM outbox WHERE key = $1", str(key))
    assert len(events) == 1
    event = events[0]
    assert event["topic"] == "moderation.requests"
    assert event["published_at"] is None
    payload = json.loads(event["payload"])
    assert payload["event_id"] == str(event["event_id"])
    assert payload["task_id"] == task_id
    assert payload["item_id"] == key
    assert datetime.fromisoformat(payload["created_at"]) == task["created_at"]


async def test_enqueue_missing_item(api, catalog, item_id):
    key = await item_id(False, 1)
    await catalog.execute("DELETE FROM items WHERE id = $1", key)
    assert (await api.post("/async_predict", json={"item_id": key})).status_code == 404
    assert not await catalog.fetchval("SELECT EXISTS(SELECT FROM outbox WHERE key = $1)", str(key))


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 1.5},
        {"item_id": True},
        {"item_id": 2**63},
    ],
)
async def test_enqueue_invalid_id(api, body):
    assert (await api.post("/async_predict", json=body)).status_code == 400


@pytest.mark.parametrize(
    ("status", "violation", "error"),
    [("pending", None, None), ("completed", False, None), ("failed", None, "нет объявления")],
)
async def test_get_result(api, catalog, item_id, status, violation, error):
    key = await item_id(True, 1)
    task_id = await catalog.fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation, error_message, processed_at)
        VALUES ($1, $2, $3, $4, CASE WHEN $2 = 'pending' THEN NULL ELSE now() END)
        RETURNING id
        """,
        key,
        status,
        violation,
        error,
    )
    response = await api.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": status,
        "is_violation": violation,
        "error_message": error,
    }


@pytest.mark.parametrize("key", ["-1", "0", "text", str(2**63)])
async def test_get_invalid_task_id(api, key):
    assert (await api.get(f"/moderation_result/{key}")).status_code == 400


async def test_missing_result(api, catalog):
    missing = await catalog.fetchval(
        "SELECT nextval(pg_get_serial_sequence('moderation_results', 'id'))"
    )
    assert (await api.get(f"/moderation_result/{missing}")).status_code == 404


async def test_failed_outbox_insert_rolls_back_task(catalog, item_id):
    key = await item_id(False, 0)
    # Ограничение действует только внутри транзакции этого теста.
    await catalog.execute(f"ALTER TABLE outbox ADD CHECK (key <> '{key}') NOT VALID")
    with pytest.raises(asyncpg.CheckViolationError):
        await TaskRepository(catalog).enqueue(key)
    assert not await catalog.fetchval(
        "SELECT EXISTS(SELECT FROM moderation_results WHERE item_id = $1)", key
    )
