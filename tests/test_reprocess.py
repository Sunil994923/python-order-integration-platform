from app.models.schemas import OrderStatus


VALID_ORDER = {
    "order_id": "ORD3001",
    "customer": "Alex",
    "warehouse": "BAROTA",
    "items": [{"sku": "SKU9", "quantity": 2, "price": 15.5}],
}


def test_reprocess_failed_order(client, db_session, fake_producer):
    assert client.post("/api/orders", json=VALID_ORDER).status_code == 201

    # Mark as DLQ to allow reprocess
    from app.database.repository import get_order_by_id

    order = get_order_by_id(db_session, "ORD3001")
    order.status = OrderStatus.DLQ.value
    order.last_error = "forced for test"
    db_session.commit()

    fake_producer.published.clear()
    response = client.post("/api/orders/ORD3001/reprocess")
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "PENDING"
    assert body["event_id"]
    assert len(fake_producer.published) == 1


def test_reprocess_rejects_processed_order(client):
    assert client.post("/api/orders", json=VALID_ORDER).status_code == 201
    # Still PENDING/not failed
    response = client.post("/api/orders/ORD3001/reprocess")
    # After create it's PENDING — reprocess not allowed
    assert response.status_code == 409
