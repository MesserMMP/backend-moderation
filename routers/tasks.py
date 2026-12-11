from typing import Annotated, Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path
from pydantic import BaseModel, ConfigDict, Field

from database import get_connection, get_results
from models import ServerErrorResponse, ValidationErrorResponse
from repositories.results import ResultRepository
from repositories.tasks import ModerationResult, TaskRepository

router = APIRouter(
    responses={400: {"model": ValidationErrorResponse}, 404: {"model": ServerErrorResponse}}
)


class TaskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: int = Field(strict=True, gt=0, le=2**63 - 1)


class QueuedTask(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


@router.post("/async_predict", status_code=202, summary="Поставить объявление в очередь модерации")
async def async_predict(
    body: TaskRequest, connection: Annotated[asyncpg.Connection, Depends(get_connection)]
) -> QueuedTask:
    task_id = await TaskRepository(connection).enqueue(body.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return QueuedTask(task_id=task_id)


@router.get("/moderation_result/{task_id}", summary="Получить результат модерации")
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2**63 - 1)],
    results: Annotated[ResultRepository, Depends(get_results)],
) -> ModerationResult:
    result = await results.get_task(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return result
