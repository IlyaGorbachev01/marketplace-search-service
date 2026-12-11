from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import Response

from src.infrastructure.persistence.database import (
    create_engine,
    create_session_factory,
)
from src.metrics import metrics
from src.presentation.api.dependencies import setup
from src.presentation.api.routes.public import router as public_router
from src.settings import Settings
from src.tracing import TraceIdMiddleware


def create_app() -> FastAPI:
    settings = Settings()

    engine = create_engine(settings)
    session_factory = create_session_factory(engine)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        setup(settings, session_factory)
        yield

    app = FastAPI(title="Search Service", lifespan=lifespan)
    app.add_middleware(TraceIdMiddleware)
    app.include_router(public_router)

    @app.get("/health", include_in_schema=False)
    @app.get("/", include_in_schema=False)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics() -> Response:
        return Response(
            content=metrics.registry.render(),
            media_type="text/plain; version=0.0.4",
        )

    return app
