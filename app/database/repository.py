"""Data-access helpers for orders and integration events."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.database.models import DeadLetterEvent, IntegrationEvent, Order, OrderItem
from app.models.schemas import OrderCreateRequest, OrderStatus


def create_order(
    db: Session,
    request: OrderCreateRequest,
    *,
    warehouse_id: str,
    wms_payload: dict[str, Any],
    correlation_id: str,
    event_id: str,
) -> Order:
    order = Order(
        order_id=request.order_id,
        customer=request.customer,
        warehouse_code=request.warehouse,
        warehouse_id=warehouse_id,
        status=OrderStatus.PENDING.value,
        correlation_id=correlation_id,
        event_id=event_id,
        attempt_count=0,
        wms_payload_json=json.dumps(wms_payload),
        source_payload_json=request.model_dump_json(),
        items=[
            OrderItem(sku=item.sku, quantity=item.quantity, unit_price=item.price)
            for item in request.items
        ],
    )
    db.add(order)
    db.flush()
    return order


def get_order_by_id(db: Session, order_id: str) -> Order | None:
    stmt = (
        select(Order)
        .options(selectinload(Order.items), selectinload(Order.events))
        .where(Order.order_id == order_id)
    )
    return db.scalar(stmt)


def list_orders(db: Session, *, skip: int = 0, limit: int = 50) -> tuple[list[Order], int]:
    from sqlalchemy import func

    total = db.scalar(select(func.count()).select_from(Order)) or 0
    stmt = (
        select(Order)
        .options(selectinload(Order.items))
        .order_by(Order.created_at.desc())
        .offset(skip)
        .limit(limit)
    )
    return list(db.scalars(stmt).all()), int(total)


def add_integration_event(
    db: Session,
    *,
    event_id: str,
    order_id: str,
    topic: str,
    status: str,
    payload: dict[str, Any],
    attempt_count: int = 0,
    last_error: str | None = None,
) -> IntegrationEvent:
    event = IntegrationEvent(
        event_id=event_id,
        order_id=order_id,
        topic=topic,
        status=status,
        attempt_count=attempt_count,
        last_error=last_error,
        payload_json=json.dumps(payload),
    )
    db.add(event)
    db.flush()
    return event


def get_event_by_id(db: Session, event_id: str) -> IntegrationEvent | None:
    return db.scalar(select(IntegrationEvent).where(IntegrationEvent.event_id == event_id))


def mark_event_processed(db: Session, event: IntegrationEvent) -> None:
    event.status = "PROCESSED"
    event.updated_at = datetime.now(timezone.utc)


def update_order_status(
    db: Session,
    order: Order,
    *,
    status: OrderStatus,
    attempt_count: int | None = None,
    last_error: str | None = None,
) -> None:
    order.status = status.value
    if attempt_count is not None:
        order.attempt_count = attempt_count
    if last_error is not None:
        order.last_error = last_error
    order.updated_at = datetime.now(timezone.utc)


def save_dead_letter(
    db: Session,
    *,
    event_id: str,
    order_id: str | None,
    topic: str,
    payload: dict[str, Any],
    error: str,
) -> DeadLetterEvent:
    existing = db.scalar(select(DeadLetterEvent).where(DeadLetterEvent.event_id == event_id))
    if existing:
        existing.error = error
        existing.payload_json = json.dumps(payload)
        existing.failed_at = datetime.now(timezone.utc)
        return existing

    dlq = DeadLetterEvent(
        event_id=event_id,
        order_id=order_id,
        topic=topic,
        payload_json=json.dumps(payload),
        error=error,
    )
    db.add(dlq)
    db.flush()
    return dlq


def mark_dead_letter_reprocessed(db: Session, event_id: str) -> None:
    dlq = db.scalar(select(DeadLetterEvent).where(DeadLetterEvent.event_id == event_id))
    if dlq:
        dlq.reprocessed_at = datetime.now(timezone.utc)
