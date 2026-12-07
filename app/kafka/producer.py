"""Kafka producer for order-created and DLQ events."""

from __future__ import annotations

import json
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError

from app.config import Settings
from app.utils.logging import get_logger

logger = get_logger(__name__)


class OrderEventProducer:
    def __init__(self, settings: Settings, producer: KafkaProducer | None = None):
        self.settings = settings
        self._producer = producer

    def _get_producer(self) -> KafkaProducer:
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
                acks="all",
                retries=3,
                linger_ms=10,
            )
        return self._producer

    def publish(self, topic: str, event: dict[str, Any], key: str | None = None) -> None:
        producer = self._get_producer()
        future = producer.send(topic, value=event, key=key)
        try:
            record = future.get(timeout=10)
            logger.info(
                "Published Kafka event",
                extra={
                    "topic": topic,
                    "event_id": event.get("event_id"),
                    "order_id": event.get("order_id"),
                },
            )
            logger.debug(
                "Kafka metadata partition=%s offset=%s",
                getattr(record, "partition", None),
                getattr(record, "offset", None),
            )
        except KafkaError as exc:
            logger.exception(
                "Kafka publish failed",
                extra={"topic": topic, "event_id": event.get("event_id"), "error_code": "KAFKA_PUBLISH"},
            )
            raise RuntimeError(f"Failed to publish to topic '{topic}': {exc}") from exc

    def publish_order_created(self, event: dict[str, Any], key: str) -> None:
        self.publish(self.settings.kafka_orders_topic, event, key=key)

    def publish_dlq(self, event: dict[str, Any], key: str | None = None) -> None:
        self.publish(self.settings.kafka_dlq_topic, event, key=key)

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush()
            self._producer.close()
            self._producer = None
