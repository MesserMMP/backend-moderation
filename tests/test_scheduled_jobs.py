import fcntl
import json
import os
from unittest.mock import AsyncMock

import asyncpg
import pytest

from database import DEFAULT_DSN
from jobs import moderation_monitor as monitor
from jobs.outbox_cleanup import LOCK_ID, cleanup

pytestmark = pytest.mark.anyio


async def test_monitor_database_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "LOG_DIR", tmp_path)
    monkeypatch.setattr(asyncpg, "connect", AsyncMock(side_effect=ConnectionRefusedError("down")))
    assert await monitor.main() == 1
    row = json.loads((tmp_path / "moderation_monitor.log").read_text())
    assert row["ok"] is False
    assert row["error"] == "down"


async def test_monitor_skips_overlapping_execution(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "LOG_DIR", tmp_path)
    connect = AsyncMock()
    monkeypatch.setattr(asyncpg, "connect", connect)
    with (tmp_path / "moderation_monitor.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert await monitor.main() == 0
    connect.assert_not_called()
    assert not (tmp_path / "moderation_monitor.log").exists()


@pytest.fixture
async def job_tables(catalog):
    # Изолируем выборки по всей таблице от задач, оставшихся после ручного запуска.
    for table in ("moderation_results", "outbox", "processed_events"):
        await catalog.execute(f"CREATE TEMP TABLE {table} (LIKE public.{table} INCLUDING ALL)")
    return catalog


@pytest.mark.integration
async def test_monitor_metrics(job_tables):
    conn = job_tables
    empty = await monitor.metrics(conn)
    assert empty == {
        "pending_count": 0,
        "pending_oldest_seconds": 0,
        "unpublished_count": 0,
        "unpublished_oldest_seconds": 0,
        "failed_last_hour": 0,
        "alert": False,
    }
    await conn.execute("""
        INSERT INTO moderation_results (status, created_at, processed_at, error_message) VALUES
        ('pending', now() - interval '600 seconds', NULL, NULL),
        ('failed', now() - interval '2 hours', now() - interval '2 hours', 'old'),
        ('failed', now(), now(), 'new');
        INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at) VALUES
        (gen_random_uuid(), 'test', '1', '{}', now() - interval '90 seconds', NULL),
        (gen_random_uuid(), 'test', '2', '{}', now() - interval '2 hours', now())
    """)
    assert await monitor.metrics(conn) == {
        "pending_count": 1,
        "pending_oldest_seconds": 600,
        "unpublished_count": 1,
        "unpublished_oldest_seconds": 90,
        "failed_last_hour": 1,
        "alert": False,
    }
    await conn.execute("""
        UPDATE moderation_results SET created_at = now() - interval '601 seconds'
        WHERE status = 'pending'
    """)
    assert (await monitor.metrics(conn))["alert"] is True


@pytest.mark.integration
async def test_cleanup_respects_retention(job_tables):
    conn = job_tables
    await conn.execute("""
        INSERT INTO outbox (event_id, topic, key, payload, published_at) VALUES
        (gen_random_uuid(), 'test', 'old', '{}', now() - interval '25 hours'),
        (gen_random_uuid(), 'test', 'boundary', '{}', now() - interval '1 day'),
        (gen_random_uuid(), 'test', 'pending', '{}', NULL);
        INSERT INTO processed_events (event_id, processed_at) VALUES
        (gen_random_uuid(), now() - interval '8 days'),
        (gen_random_uuid(), now() - interval '7 days')
    """)
    assert await cleanup(conn)
    assert [row["key"] for row in await conn.fetch("SELECT key FROM outbox ORDER BY key")] == [
        "boundary",
        "pending",
    ]
    assert await conn.fetchval("SELECT count(*) FROM processed_events") == 1
    assert await conn.fetchval(
        "SELECT processed_at = now() - interval '7 days' FROM processed_events"
    )


@pytest.mark.integration
async def test_cleanup_yields_to_another_session(catalog):
    other = await asyncpg.connect(os.getenv("DATABASE_URL", DEFAULT_DSN))
    try:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID)
        assert not await cleanup(catalog)
    finally:
        await other.close()
