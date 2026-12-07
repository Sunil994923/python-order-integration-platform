import json

from app.database import repository
from app.database.models import Order, OrderItem
from app.kafka.consumer import OrderEventConsumer
from app.models.schemas import OrderStatus
from app.services.errors import PermanentProcessingError, TransientProcessingError
from tests.conftest import FakeProducer


def _seed_order(db_session, order_id: str = "ORD2001", event_id: str = "evt-1"):
    order = Order(
        order_id=order_id,
        customer="Jane",
        warehouse_code="BAROTA",
        warehouse_id="80679",
        status=OrderStatus.PENDING.value,
        correlation_id="corr-1",
        event_id=event_id,
        attempt_count=0,
        wms_payload_json=json.dumps(
            {
                "document_type": "WAREHOUSE_ORDER",
                "external_reference": order_id,
                "warehouse_id": "80679",
                "order_lines": [{"item_code": "SKU1", "ordered_quantity": 1, "unit_price": 10}],
            }
        ),
        items=[OrderItem(sku="SKU1", quantity=1, unit_price=10.0)],
    )
    db_session.add(order)
    repository.add_integration_event(
        db_session,
        event_id=event_id,
        order_id=order_id,
        topic="orders.created",
        status="PUBLISHED",
        payload={"event_id": event_id, "order_id": order_id},
    )
    db_session.commit()
    return order


def _event(order_id="ORD2001", event_id="evt-1", attempt=1, payload=None):
    return {
        "event_id": event_id,
        "event_type": "ORDER_CREATED",
        "event_version": 1,
        "occurred_at": "2026-11-19T10:00:00Z",
        "correlation_id": "corr-1",
        "order_id": order_id,
        "attempt": attempt,
        "payload": payload
        or {
            "document_type": "WAREHOUSE_ORDER",
            "external_reference": order_id,
            "warehouse_id": "80679",
            "order_lines": [{"item_code": "SKU1", "ordered_quantity": 1, "unit_price": 10}],
        },
    }


def test_consumer_processes_successfully(settings, db_session, session_factory, fake_producer: FakeProducer):
    _seed_order(db_session)
    consumer = OrderEventConsumer(
        settings,
        producer=fake_producer,
        session_factory=session_factory,
    )
    consumer.process_event(_event())
    order = repository.get_order_by_id(session_factory(), "ORD2001")
    assert order.status == OrderStatus.PROCESSED.value


def test_consumer_idempotent_skip(settings, db_session, session_factory, fake_producer: FakeProducer):
    _seed_order(db_session)
    consumer = OrderEventConsumer(
        settings,
        producer=fake_producer,
        session_factory=session_factory,
    )
    consumer.process_event(_event())
    consumer.process_event(_event())
    order = repository.get_order_by_id(session_factory(), "ORD2001")
    assert order.status == OrderStatus.PROCESSED.value
    assert fake_producer.published == []


def test_consumer_retry_then_success(settings, db_session, session_factory, fake_producer: FakeProducer):
    _seed_order(db_session)
    calls = {"n": 0}

    def flaky(event, db):  # noqa: ARG001
        calls["n"] += 1
        if calls["n"] == 1:
            raise TransientProcessingError("temporary")

    consumer = OrderEventConsumer(
        settings,
        producer=fake_producer,
        session_factory=session_factory,
        process_hook=flaky,
    )
    consumer.process_event(_event(attempt=1))
    assert len(fake_producer.published) == 1
    topic, retry_event, _ = fake_producer.published[0]
    assert topic == "orders.created"
    assert retry_event["attempt"] == 2

    consumer.process_event(retry_event)
    order = repository.get_order_by_id(session_factory(), "ORD2001")
    assert order.status == OrderStatus.PROCESSED.value


def test_consumer_permanent_failure_to_dlq(settings, db_session, session_factory, fake_producer: FakeProducer):
    _seed_order(db_session)

    def boom(event, db):  # noqa: ARG001
        raise PermanentProcessingError("bad data")

    consumer = OrderEventConsumer(
        settings,
        producer=fake_producer,
        session_factory=session_factory,
        process_hook=boom,
    )
    consumer.process_event(_event())
    order = repository.get_order_by_id(session_factory(), "ORD2001")
    assert order.status == OrderStatus.DLQ.value
    assert fake_producer.published[-1][0] == "orders.dlq"


def test_consumer_exhausted_retries_to_dlq(settings, db_session, session_factory, fake_producer: FakeProducer):
    _seed_order(db_session)

    def always_fail(event, db):  # noqa: ARG001
        raise TransientProcessingError("down")

    consumer = OrderEventConsumer(
        settings,
        producer=fake_producer,
        session_factory=session_factory,
        process_hook=always_fail,
    )
    consumer.process_event(_event(attempt=3))
    order = repository.get_order_by_id(session_factory(), "ORD2001")
    assert order.status == OrderStatus.DLQ.value
    assert any(topic == "orders.dlq" for topic, _, _ in fake_producer.published)
