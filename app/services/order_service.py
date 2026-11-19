"""Order orchestration: validate → transform → persist → publish."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

from fastapi import HTTPException, status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import Settings
from app.database import repository
from app.database.models import Order
from app.kafka.producer import OrderEventProducer
from app.models.schemas import (
    OrderCreateRequest,
    OrderEventEnvelope,
    OrderItemResponse,
    OrderListResponse,
    OrderResponse,
    OrderStatus,
    ReprocessResponse,
)
from app.services.transformation import TransformationError, transform_to_wms
from app.utils.logging import get_logger

logger = get_logger(__name__)


def _to_response(order: Order) -> OrderResponse:
    wms_payload = json.loads(order.wms_payload_json) if order.wms_payload_json else None
    return OrderResponse(
        order_id=order.order_id,
        customer=order.customer,
        warehouse_code=order.warehouse_code,
        warehouse_id=order.warehouse_id,
        status=OrderStatus(order.status),
        correlation_id=order.correlation_id,
        event_id=order.event_id,
        attempt_count=order.attempt_count,
        last_error=order.last_error,
        wms_payload=wms_payload,
        items=[
            OrderItemResponse(sku=i.sku, quantity=i.quantity, unit_price=i.unit_price)
            for i in order.items
        ],
        created_at=order.created_at,
        updated_at=order.updated_at,
    )


class OrderService:
    def __init__(self, db: Session, settings: Settings, producer: OrderEventProducer):
        self.db = db
        self.settings = settings
        self.producer = producer

    def create_order(self, request: OrderCreateRequest, correlation_id: str) -> OrderResponse:
        existing = repository.get_order_by_id(self.db, request.order_id)
        if existing:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Order '{request.order_id}' already exists",
            )

        try:
            wms = transform_to_wms(request, self.settings)
        except TransformationError as exc:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc

        event_id = f"evt-{uuid.uuid4()}"
        wms_payload = wms.model_dump()

        try:
            order = repository.create_order(
                self.db,
                request,
                warehouse_id=wms.warehouse_id,
                wms_payload=wms_payload,
                correlation_id=correlation_id,
                event_id=event_id,
            )
            envelope = OrderEventEnvelope(
                event_id=event_id,
                occurred_at=datetime.now(timezone.utc),
                correlation_id=correlation_id,
                order_id=request.order_id,
                attempt=1,
                payload=wms_payload,
            )
            event_dict = json.loads(envelope.model_dump_json())
            self.producer.publish_order_created(event_dict, key=request.order_id)
            repository.add_integration_event(
                self.db,
                event_id=event_id,
                order_id=request.order_id,
                topic=self.settings.kafka_orders_topic,
                status="PUBLISHED",
                payload=event_dict,
                attempt_count=0,
            )
            self.db.commit()
            self.db.refresh(order)
        except IntegrityError as exc:
            self.db.rollback()
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Order '{request.order_id}' already exists",
            ) from exc
        except Exception as exc:
            self.db.rollback()
            logger.exception(
                "Failed to create/publish order",
                extra={"order_id": request.order_id, "error_code": "ORDER_CREATE_FAILED"},
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Order accepted path failed: {exc}",
            ) from exc

        logger.info(
            "Order accepted and published",
            extra={
                "order_id": request.order_id,
                "event_id": event_id,
                "processing_status": OrderStatus.PENDING.value,
            },
        )
        return _to_response(order)

    def get_order(self, order_id: str) -> OrderResponse:
        order = repository.get_order_by_id(self.db, order_id)
        if not order:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
        return _to_response(order)

    def list_orders(self, skip: int = 0, limit: int = 50) -> OrderListResponse:
        orders, total = repository.list_orders(self.db, skip=skip, limit=limit)
        return OrderListResponse(total=total, items=[_to_response(o) for o in orders])

    def reprocess_order(self, order_id: str, correlation_id: str) -> ReprocessResponse:
        order = repository.get_order_by_id(self.db, order_id)
        if not order:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")

        if order.status not in {OrderStatus.FAILED.value, OrderStatus.DLQ.value}:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Order '{order_id}' is in status {order.status} and cannot be reprocessed",
            )

        if not order.wms_payload_json:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Order has no stored WMS payload to reprocess",
            )

        previous_event_id = order.event_id
        new_event_id = f"evt-{uuid.uuid4()}"
        wms_payload = json.loads(order.wms_payload_json)
        envelope = OrderEventEnvelope(
            event_id=new_event_id,
            occurred_at=datetime.now(timezone.utc),
            correlation_id=correlation_id,
            order_id=order_id,
            attempt=1,
            payload=wms_payload,
        )
        event_dict = json.loads(envelope.model_dump_json())

        try:
            order.status = OrderStatus.PENDING.value
            order.correlation_id = correlation_id
            order.event_id = new_event_id
            order.attempt_count = 0
            order.last_error = None
            self.producer.publish_order_created(event_dict, key=order_id)
            repository.add_integration_event(
                self.db,
                event_id=new_event_id,
                order_id=order_id,
                topic=self.settings.kafka_orders_topic,
                status="PUBLISHED",
                payload=event_dict,
                attempt_count=0,
            )
            if previous_event_id:
                repository.mark_dead_letter_reprocessed(self.db, previous_event_id)
            self.db.commit()
        except Exception as exc:
            self.db.rollback()
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Reprocess publish failed: {exc}",
            ) from exc

        return ReprocessResponse(
            order_id=order_id,
            status=OrderStatus.PENDING,
            message="Order requeued for processing",
            event_id=new_event_id,
            correlation_id=correlation_id,
        )
