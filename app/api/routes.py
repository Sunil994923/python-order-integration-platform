"""REST API routes for the order integration platform."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Response, status

from app.api.deps import get_correlation, get_order_service
from app.config import Settings, get_settings
from app.models.schemas import (
    HealthResponse,
    OrderCreateRequest,
    OrderListResponse,
    OrderResponse,
    ReprocessResponse,
)
from app.services.order_service import OrderService

router = APIRouter()


@router.get("/health", response_model=HealthResponse, tags=["Health"])
def health(settings: Settings = Depends(get_settings)) -> HealthResponse:
    return HealthResponse(
        status="ok",
        service=settings.app_name,
        environment=settings.app_env,
        database="sqlite",
        kafka_bootstrap_servers=settings.kafka_bootstrap_servers,
    )


@router.post(
    "/api/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Orders"],
)
def create_order(
    payload: OrderCreateRequest,
    response: Response,
    correlation_id: str = Depends(get_correlation),
    service: OrderService = Depends(get_order_service),
) -> OrderResponse:
    result = service.create_order(payload, correlation_id=correlation_id)
    response.headers["X-Correlation-ID"] = correlation_id
    return result


@router.get("/api/orders", response_model=OrderListResponse, tags=["Orders"])
def list_orders(
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    service: OrderService = Depends(get_order_service),
) -> OrderListResponse:
    return service.list_orders(skip=skip, limit=limit)


@router.get("/api/orders/{order_id}", response_model=OrderResponse, tags=["Orders"])
def get_order(
    order_id: str,
    service: OrderService = Depends(get_order_service),
) -> OrderResponse:
    return service.get_order(order_id)


@router.post(
    "/api/orders/{order_id}/reprocess",
    response_model=ReprocessResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Orders"],
)
def reprocess_order(
    order_id: str,
    response: Response,
    correlation_id: str = Depends(get_correlation),
    service: OrderService = Depends(get_order_service),
) -> ReprocessResponse:
    result = service.reprocess_order(order_id, correlation_id=correlation_id)
    response.headers["X-Correlation-ID"] = correlation_id
    return result
