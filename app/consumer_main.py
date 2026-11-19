"""Standalone Kafka consumer process entrypoint.

Usage (from project root, with venv active):
    python -m app.consumer_main
"""

from __future__ import annotations

import signal
import sys

from app.config import get_settings
from app.database.session import init_db
from app.kafka.consumer import OrderEventConsumer
from app.utils.logging import configure_logging, get_logger

logger = get_logger(__name__)


def main() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    init_db()

    consumer = OrderEventConsumer(settings)

    def _handle_signal(signum, frame):  # noqa: ARG001
        logger.info("Shutdown signal received")
        consumer.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger.info(
        "Starting order consumer",
        extra={
            "topic": settings.kafka_orders_topic,
            "processing_status": "CONSUMER_BOOT",
        },
    )
    consumer.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
