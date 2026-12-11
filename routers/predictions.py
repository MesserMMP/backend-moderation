from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, Response
from redis.exceptions import RedisError

from database import get_results
from models import PredictionRequest, ServerErrorResponse, ValidationErrorResponse
from repositories.results import ResultRepository
from services.audit import record_prediction
from services.moderation import ModerationService

router = APIRouter()


def get_moderation_service(request: Request) -> ModerationService:
    return request.app.state.moderation_service


@router.post(
    "/predict",
    response_model=bool,
    summary="Проверить объявление на нарушения",
    description="true — есть нарушения; false — нарушений нет.",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        500: {"model": ServerErrorResponse, "description": "Внутренняя ошибка сервера"},
    },
)
def predict(
    item: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = service.predict(item)
    background_tasks.add_task(record_prediction, item.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    summary="Проверить объявление по идентификатору",
    responses={
        400: {"model": ValidationErrorResponse},
        404: {"model": ServerErrorResponse, "description": "Объявление не найдено"},
        500: {"model": ServerErrorResponse},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2**63 - 1)],
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
    results: Annotated[ResultRepository, Depends(get_results)],
) -> bool:
    result = await results.predict(item_id, service)
    if result is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    background_tasks.add_task(record_prediction, item_id, result, "/simple_predict")
    return result


@router.post(
    "/close",
    status_code=204,
    summary="Закрыть объявление и удалить результаты модерации",
    responses={
        400: {"model": ValidationErrorResponse},
        404: {"model": ServerErrorResponse},
        503: {"model": ServerErrorResponse},
    },
)
async def close(
    item_id: Annotated[int, Query(gt=0, le=2**63 - 1)],
    results: Annotated[ResultRepository, Depends(get_results)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> Response:
    try:
        found = await results.close(item_id)
    except RedisError as exc:
        raise HTTPException(status_code=503, detail="Не удалось очистить кеш модерации") from exc
    if not found:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    service.repository.discard(item_id)
    return Response(status_code=204)
