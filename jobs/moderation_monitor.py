import asyncio
import fcntl
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

from database import DEFAULT_DSN

LOG_DIR = Path("logs")


async def metrics(conn: asyncpg.Connection) -> dict:
    row = await conn.fetchrow("""
        SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
               coalesce(extract(epoch FROM now() - min(created_at)
                   FILTER (WHERE status = 'pending')), 0)::float8 AS pending_oldest_seconds,
               count(*) FILTER (WHERE status = 'failed'
                   AND processed_at >= now() - interval '1 hour') AS failed_last_hour
        FROM moderation_results
    """)
    outbox = await conn.fetchrow("""
        SELECT count(*) AS unpublished_count,
               coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
                   AS unpublished_oldest_seconds
        FROM outbox WHERE published_at IS NULL
    """)
    return {**row, **outbox, "alert": row["pending_oldest_seconds"] > 600}


async def main() -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / "moderation_monitor.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0

        record = {"timestamp": datetime.now(UTC).isoformat()}
        try:
            conn = await asyncpg.connect(
                os.getenv("DATABASE_URL", DEFAULT_DSN), timeout=5, command_timeout=10
            )
            try:
                record.update(ok=True, **await metrics(conn))
            finally:
                await conn.close()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError, ValueError) as exc:
            record.update(ok=False, error=str(exc) or type(exc).__name__)

        with (LOG_DIR / "moderation_monitor.log").open("a", encoding="utf-8") as log:
            log.write(json.dumps(record, ensure_ascii=False) + "\n")
        return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
