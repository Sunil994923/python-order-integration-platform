"""Pydantic request/response and event models."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"
    DLQ = "DLQ"


class OrderItemRequest(BaseModel):
    sku: str = Field(..., min_length=1, max_length=64, examples=["SKU101"])
    quantity: int = Field(..., gt=0, examples=[5])
    price: float = Field(..., ge=0, examples=[200.0])


class OrderCreateRequest(BaseModel):
    order_id: str = Field(..., min_length=1, max_length=64, examples=["ORD1001"])
    customer: str = Field(..., min_length=1, max_length=128, examples=["John"])
    warehouse: str = Field(..., min_length=1, max_length=32, examples=["BAROTA"])
    items: list[OrderItemRequest] = Field(..., min_length=1)

    @field_validator("warehouse")
    @classmethod
    def warehouse_uppercase(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("order_id", "customer")
    @classmethod
    def strip_text(cls, value: str) -> str:
        return value.strip()


class OrderItemResponse(BaseModel):
    sku: str
    quantity: int
    unit_price: float


class OrderResponse(BaseModel):
    order_id: str
    customer: str
    warehouse_code: str
    warehouse_id: str | None = None
    status: OrderStatus
    correlation_id: str | None = None
    event_id: str | None = None
    attempt_count: int = 0
    last_error: str | None = None
    wms_payload: dict[str, Any] | None = None
    items: list[OrderItemResponse] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class OrderListResponse(BaseModel):
    total: int
    items: list[OrderResponse]


class HealthResponse(BaseModel):
    status: str
    service: str
    environment: str
    database: str
    kafka_bootstrap_servers: str


class ReprocessResponse(BaseModel):
    order_id: str
    status: OrderStatus
    message: str
    event_id: str | None = None
    correlation_id: str | None = None


class WmsOrderLine(BaseModel):
    item_code: str
    ordered_quantity: int
    unit_price: float


class WmsOrderPayload(BaseModel):
    document_type: str = "WAREHOUSE_ORDER"
    external_reference: str
    warehouse_id: str
    order_lines: list[WmsOrderLine]


class OrderEventEnvelope(BaseModel):
    event_id: str
    event_type: str = "ORDER_CREATED"
    event_version: int = 1
    occurred_at: datetime
    correlation_id: str
    order_id: str
    attempt: int = 1
    payload: dict[str, Any]
