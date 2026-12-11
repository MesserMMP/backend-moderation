import logging
from collections.abc import Iterable

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from repositories.tasks import ModerationResult

logger = logging.getLogger(__name__)

# Пятнадцати минут хватает для повторных запросов клиента. После этого
# неиспользуемые результаты освобождают память; закрытие удаляет их сразу.
RESULT_TTL_SECONDS = 15 * 60


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation") -> None:
        self.client = client
        self.prefix = prefix

    async def _get(self, key: str) -> bytes | str | None:
        try:
            return await self.client.get(key)
        except RedisError:
            logger.warning("Redis GET failed for %s", key, exc_info=True)
            return None

    async def _set(self, key: str, value: str) -> None:
        try:
            await self.client.set(key, value, ex=RESULT_TTL_SECONDS)
        except RedisError:
            logger.warning("Redis SET failed for %s", key, exc_info=True)

    async def get_item(self, item_id: int) -> bool | None:
        value = await self._get(f"{self.prefix}:item:{item_id}")
        if value in ("1", b"1"):
            return True
        if value in ("0", b"0"):
            return False
        return None

    async def set_item(self, item_id: int, result: bool) -> None:
        await self._set(f"{self.prefix}:item:{item_id}", "1" if result else "0")

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self._get(f"{self.prefix}:task:{task_id}")
        if value is None:
            return None
        try:
            return ModerationResult.model_validate_json(value)
        except ValidationError:
            logger.warning("Invalid cached result for task %s", task_id)
            return None

    async def set_task(self, result: ModerationResult) -> None:
        await self._set(f"{self.prefix}:task:{result.task_id}", result.model_dump_json())

    async def delete(self, item_id: int, task_ids: Iterable[int]) -> None:
        keys = [f"{self.prefix}:item:{item_id}"]
        keys.extend(f"{self.prefix}:task:{task_id}" for task_id in task_ids)
        # При ошибке DEL вызывающая транзакция должна откатить закрытие объявления.
        await self.client.delete(*keys)
