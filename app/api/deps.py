"""FastAPI dependencies."""

from __future__ import annotations

from collections.abc import Generator

from fastapi import Depends, Header, Request
from sqlalchemy.orm import Session

from app.config import Settings, get_settings
from app.database.session import get_db
from app.kafka.producer import OrderEventProducer
from app.services.order_service import OrderService
from app.utils.correlation import new_correlation_id, set_correlation_id


def get_correlation(
    request: Request,
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> str:
    correlation_id = x_correlation_id or new_correlation_id()
    set_correlation_id(correlation_id)
    request.state.correlation_id = correlation_id
    return correlation_id


def get_producer(settings: Settings = Depends(get_settings)) -> OrderEventProducer:
    return OrderEventProducer(settings)


def get_order_service(
    db: Session = Depends(get_db),
    settings: Settings = Depends(get_settings),
    producer: OrderEventProducer = Depends(get_producer),
) -> Generator[OrderService, None, None]:
    service = OrderService(db=db, settings=settings, producer=producer)
    try:
        yield service
    finally:
        producer.close()
