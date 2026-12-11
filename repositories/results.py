import asyncio

import asyncpg

from repositories.cache import PredictionCache
from repositories.items import ItemRepository
from repositories.tasks import ModerationResult, TaskRepository
from services.moderation import ModerationService


class ResultRepository:
    def __init__(self, pool: asyncpg.Pool, cache: PredictionCache) -> None:
        self.pool = pool
        self.cache = cache

    async def predict(self, item_id: int, service: ModerationService) -> bool | None:
        cached = await self.cache.get_item(item_id)
        if cached is not None:
            return cached

        async with self.pool.acquire(timeout=5) as conn, conn.transaction():
            # До записи в Redis держим блокировку объявления: /close не сможет
            # удалить ключ, пока этот запрос ещё готовится его записать.
            item = await ItemRepository(conn).for_prediction(item_id, lock=True)
            if item is None:
                return None
            result = await asyncio.to_thread(service.predict, item)
            await self.cache.set_item(item_id, result)
            return result

    async def get_task(self, task_id: int) -> ModerationResult | None:
        cached = await self.cache.get_task(task_id)
        if cached is not None:
            return cached
        async with self.pool.acquire(timeout=5) as conn, conn.transaction():
            result = await TaskRepository(conn).get(task_id)
            # pending может измениться сразу после ответа. В Redis попадают
            # только окончательные решения, которые затем удаляет /close.
            if result is not None and result.status != "pending":
                await self.cache.set_task(result)
            return result

    async def close(self, item_id: int) -> bool:
        async with self.pool.acquire(timeout=5) as conn, conn.transaction():
            found = await conn.fetchval(
                "UPDATE items SET is_closed = true WHERE id = $1 RETURNING id", item_id
            )
            if found is None:
                return False
            tasks = await conn.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await self.cache.delete(item_id, [task["id"] for task in tasks])
            return True
