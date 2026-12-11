import os
from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import asyncpg
import httpx
import pytest
from fastapi.testclient import TestClient

from database import DEFAULT_DSN, get_connection, get_results
from main import create_app
from models import PredictionRequest
from repositories.cache import PredictionCache
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository
from repositories.results import ResultRepository
from repositories.users import UserRepository


@pytest.fixture(autouse=True)
def skip_model_delay(monkeypatch):
    monkeypatch.setattr("services.moderation.sleep", lambda seconds: None)


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 42,
        "name": "Велосипед",
        "description": "Городской велосипед, пробег 200 км",
        "category": 3,
        "images_qty": 0,
    }


@pytest.fixture
def item(payload):
    return PredictionRequest(**payload)


@pytest.fixture
def repository():
    return PredictionRepository()


@pytest.fixture
def app():
    return create_app()


@pytest.fixture
def client(app):
    # Позволяет проверить настоящий HTTP-ответ обработчика ошибок.
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def catalog():
    async with asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DSN), max_size=1, min_size=1
    ) as pool:
        async with pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                yield conn
            finally:
                await tx.rollback()


@pytest.fixture
async def seller(catalog):
    async def create(verified):
        return await UserRepository(catalog).create("Ирина", "Соколова", verified, 2)

    return create


@pytest.fixture
async def item_id(catalog, seller):
    async def create(verified, images):
        user_id = await seller(verified)
        return await ItemRepository(catalog).create(user_id, "Книга", "Новое издание", 1, images)

    return create


@pytest.fixture
async def api(app, catalog):
    # Запрос и подготовка данных используют одну транзакцию, откатываемую после теста.
    async def test_connection():
        return catalog

    pool = Mock(acquire=lambda timeout: nullcontext(catalog))
    cache = AsyncMock(spec=PredictionCache)
    cache.get_task.return_value = cache.get_item.return_value = None
    results = ResultRepository(pool, cache)
    app.dependency_overrides[get_results] = lambda: results
    app.dependency_overrides[get_connection] = test_connection
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client
