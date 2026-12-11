import asyncio
import os

import asyncpg

from database import DEFAULT_DSN

LOCK_ID = 5_000_001


async def cleanup(conn: asyncpg.Connection) -> bool:
    if not await conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID):
        return False

    try:
        async with conn.transaction():
            await conn.execute("DELETE FROM outbox WHERE published_at < now() - interval '1 day'")
            await conn.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
    return True


async def main() -> None:
    conn = await asyncpg.connect(os.getenv("DATABASE_URL", DEFAULT_DSN), timeout=5)
    try:
        await cleanup(conn)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
