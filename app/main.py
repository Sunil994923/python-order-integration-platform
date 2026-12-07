"""FastAPI application entrypoint."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router
from app.config import get_settings
from app.database.session import init_db
from app.utils.logging import configure_logging, get_logger

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    init_db()
    logger.info("Application started", extra={"processing_status": "API_READY"})
    yield
    logger.info("Application stopped")


def create_app() -> FastAPI:
    settings = get_settings()
    application = FastAPI(
        title="Python-Based Order Integration Platform",
        description=(
            "Local zero-cost POC demonstrating FastAPI, Apache Kafka, SQLite persistence, "
            "JSON transformation, idempotency, retries and DLQ handling. "
            "This is a personal demonstration project — not production-ready and not connected "
            "to a live WMS/JDE system."
        ),
        version="0.1.0",
        lifespan=lifespan,
    )
    application.include_router(router)
    return application


app = create_app()
