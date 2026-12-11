import json
from typing import Literal
from uuid import uuid4

import asyncpg
from pydantic import BaseModel


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class TaskRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def enqueue(self, item_id: int) -> int | None:
        async with self.connection.transaction():
            task = await self.connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
                RETURNING id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event_id = uuid4()
            payload = {
                "event_id": str(event_id),
                "task_id": task["id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await self.connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, 'moderation.requests', $2, $3::jsonb)
                """,
                event_id,
                str(item_id),
                json.dumps(payload),
            )
            return task["id"]

    async def get(self, task_id: int) -> ModerationResult | None:
        row = await self.connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1 FOR SHARE
            """,
            task_id,
        )
        return ModerationResult(**row) if row is not None else None
