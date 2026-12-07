"""Kafka consumer that processes warehouse order events with retry and DLQ."""

from __future__ import annotations

import json
import time
from typing import Any, Callable

from kafka import KafkaConsumer
from sqlalchemy.orm import Session

from app.config import Settings
from app.database import repository
from app.database.session import SessionLocal
from app.kafka.producer import OrderEventProducer
from app.models.schemas import OrderStatus
from app.services.errors import PermanentProcessingError, TransientProcessingError
from app.utils.correlation import set_correlation_id
from app.utils.logging import get_logger

logger = get_logger(__name__)


class OrderEventConsumer:
    """
    Consumes `orders.created` events.

    Processing rules (POC):
    - Idempotent on event_id (already PROCESSED → skip)
    - Transient failures retry up to max_processing_attempts
    - Permanent failures / exhausted retries → DLQ topic + dead_letter_events table
    """

    def __init__(
        self,
        settings: Settings,
        producer: OrderEventProducer | None = None,
        session_factory: Callable[[], Session] = SessionLocal,
        process_hook: Callable[[dict[str, Any], Session], None] | None = None,
    ):
        self.settings = settings
        self.producer = producer or OrderEventProducer(settings)
        self.session_factory = session_factory
        self.process_hook = process_hook or self._simulate_wms_processing
        self._running = False

    def _build_consumer(self) -> KafkaConsumer:
        return KafkaConsumer(
            self.settings.kafka_orders_topic,
            bootstrap_servers=self.settings.kafka_bootstrap_servers.split(","),
            group_id=self.settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            key_deserializer=lambda b: b.decode("utf-8") if b else None,
            consumer_timeout_ms=1000,
        )

    @staticmethod
    def _simulate_wms_processing(event: dict[str, Any], db: Session) -> None:  # noqa: ARG004
        """
        Simulated warehouse processing.

        Demo switches (place inside payload for interview demos):
        - payload.force_transient_error = true  → TransientProcessingError
        - payload.force_permanent_error = true  → PermanentProcessingError
        """
        payload = event.get("payload") or {}
        if payload.get("force_permanent_error"):
            raise PermanentProcessingError("Simulated permanent WMS validation failure")
        if payload.get("force_transient_error"):
            raise TransientProcessingError("Simulated transient WMS/network failure")

        # Happy path: nothing else to do; order status is updated by caller
        return None

    def process_event(self, event: dict[str, Any]) -> None:
        event_id = event.get("event_id")
        order_id = event.get("order_id")
        correlation_id = event.get("correlation_id")
        set_correlation_id(correlation_id)

        if not event_id or not order_id:
            raise PermanentProcessingError("Event missing event_id or order_id")

        db = self.session_factory()
        try:
            existing_event = repository.get_event_by_id(db, event_id)
            if existing_event and existing_event.status == "PROCESSED":
                logger.info(
                    "Skipping duplicate event (idempotent)",
                    extra={"event_id": event_id, "order_id": order_id, "processing_status": "DUPLICATE"},
                )
                return

            order = repository.get_order_by_id(db, order_id)
            if not order:
                raise PermanentProcessingError(f"Order '{order_id}' not found in database")

            attempt = int(event.get("attempt") or (order.attempt_count + 1))
            repository.update_order_status(
                db,
                order,
                status=OrderStatus.PROCESSING,
                attempt_count=attempt,
                last_error=None,
            )
            db.commit()

            try:
                self.process_hook(event, db)
                repository.update_order_status(
                    db, order, status=OrderStatus.PROCESSED, attempt_count=attempt, last_error=None
                )
                if existing_event:
                    repository.mark_event_processed(db, existing_event)
                else:
                    repository.add_integration_event(
                        db,
                        event_id=event_id,
                        order_id=order_id,
                        topic=self.settings.kafka_orders_topic,
                        status="PROCESSED",
                        payload=event,
                        attempt_count=attempt,
                    )
                db.commit()
                logger.info(
                    "Order processed successfully",
                    extra={
                        "order_id": order_id,
                        "event_id": event_id,
                        "attempt_number": attempt,
                        "processing_status": OrderStatus.PROCESSED.value,
                    },
                )
                return
            except PermanentProcessingError as exc:
                self._send_to_dlq(db, event, order, attempt, str(exc), permanent=True)
                return
            except TransientProcessingError as exc:
                if attempt >= self.settings.max_processing_attempts:
                    self._send_to_dlq(db, event, order, attempt, str(exc), permanent=False)
                    return
                self._retry(db, event, order, attempt, str(exc))
                return
            except Exception as exc:
                # Unexpected → treat as transient
                if attempt >= self.settings.max_processing_attempts:
                    self._send_to_dlq(db, event, order, attempt, str(exc), permanent=False)
                    return
                self._retry(db, event, order, attempt, str(exc))
                return
        finally:
            db.close()
            set_correlation_id(None)

    def _retry(
        self,
        db: Session,
        event: dict[str, Any],
        order: Any,
        attempt: int,
        error: str,
    ) -> None:
        delay = self.settings.retry_base_delay_seconds * attempt
        repository.update_order_status(
            db,
            order,
            status=OrderStatus.PENDING,
            attempt_count=attempt,
            last_error=f"Retry scheduled after attempt {attempt}: {error}",
        )
        db.commit()
        logger.warning(
            "Transient failure; republishing for retry",
            extra={
                "order_id": order.order_id,
                "event_id": event.get("event_id"),
                "attempt_number": attempt,
                "error_code": "TRANSIENT_RETRY",
                "processing_status": OrderStatus.PENDING.value,
            },
        )
        time.sleep(delay)
        retry_event = dict(event)
        retry_event["attempt"] = attempt + 1
        # Keep same event_id for idempotency tracking of the logical message
        self.producer.publish_order_created(retry_event, key=order.order_id)

    def _send_to_dlq(
        self,
        db: Session,
        event: dict[str, Any],
        order: Any,
        attempt: int,
        error: str,
        *,
        permanent: bool,
    ) -> None:
        dlq_payload = {
            "original_event": event,
            "error": error,
            "attempt": attempt,
            "permanent": permanent,
        }
        repository.update_order_status(
            db,
            order,
            status=OrderStatus.DLQ,
            attempt_count=attempt,
            last_error=error,
        )
        repository.save_dead_letter(
            db,
            event_id=event["event_id"],
            order_id=order.order_id,
            topic=self.settings.kafka_dlq_topic,
            payload=dlq_payload,
            error=error,
        )
        existing_event = repository.get_event_by_id(db, event["event_id"])
        if existing_event:
            existing_event.status = "DLQ"
            existing_event.last_error = error
            existing_event.attempt_count = attempt
        db.commit()

        self.producer.publish_dlq(dlq_payload, key=order.order_id)
        logger.error(
            "Event routed to DLQ",
            extra={
                "order_id": order.order_id,
                "event_id": event.get("event_id"),
                "attempt_number": attempt,
                "error_code": "DLQ",
                "processing_status": OrderStatus.DLQ.value,
                "topic": self.settings.kafka_dlq_topic,
            },
        )

    def run_forever(self) -> None:
        consumer = self._build_consumer()
        self._running = True
        logger.info(
            "Consumer started",
            extra={"topic": self.settings.kafka_orders_topic, "processing_status": "STARTED"},
        )
        try:
            while self._running:
                for message in consumer:
                    try:
                        self.process_event(message.value)
                        consumer.commit()
                    except Exception:
                        logger.exception(
                            "Unhandled consumer error",
                            extra={"error_code": "CONSUMER_UNHANDLED"},
                        )
                        # Do not commit so the message can be redelivered
        finally:
            consumer.close()
            self.producer.close()
            logger.info("Consumer stopped")

    def stop(self) -> None:
        self._running = False
