import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from redis.asyncio import Redis

from repositories.cache import PredictionCache
from repositories.results import ResultRepository

DEFAULT_REDIS_URL = "redis://localhost:6385/0"
DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DSN), min_size=0, max_size=10, timeout=5
    ) as pool:
        app.state.pool = pool
        async with Redis.from_url(
            os.getenv("REDIS_URL", DEFAULT_REDIS_URL), socket_timeout=1, socket_connect_timeout=1
        ) as redis:
            app.state.results = ResultRepository(pool, PredictionCache(redis))
            yield


async def get_connection(request: Request) -> AsyncIterator[asyncpg.Connection]:
    async with request.app.state.pool.acquire(timeout=5) as connection:
        yield connection


def get_results(request: Request) -> ResultRepository:
    return request.app.state.results
