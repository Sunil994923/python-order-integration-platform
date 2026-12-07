from tests.conftest import FakeProducer


VALID_ORDER = {
    "order_id": "ORD1001",
    "customer": "John",
    "warehouse": "BAROTA",
    "items": [{"sku": "SKU101", "quantity": 5, "price": 200.0}],
}


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["database"] == "sqlite"


def test_create_order_success(client, fake_producer: FakeProducer):
    response = client.post("/api/orders", json=VALID_ORDER)
    assert response.status_code == 201
    body = response.json()
    assert body["order_id"] == "ORD1001"
    assert body["status"] == "PENDING"
    assert body["warehouse_id"] == "80679"
    assert body["wms_payload"]["document_type"] == "WAREHOUSE_ORDER"
    assert len(fake_producer.published) == 1
    topic, event, key = fake_producer.published[0]
    assert topic == "orders.created"
    assert key == "ORD1001"
    assert event["payload"]["warehouse_id"] == "80679"
    assert "X-Correlation-ID" in response.headers


def test_create_order_validation_errors(client):
    # missing customer
    bad = {**VALID_ORDER, "customer": ""}
    assert client.post("/api/orders", json=bad).status_code == 422

    # empty items
    bad = {**VALID_ORDER, "items": []}
    assert client.post("/api/orders", json=bad).status_code == 422

    # negative quantity
    bad = {
        **VALID_ORDER,
        "order_id": "ORD1002",
        "items": [{"sku": "SKU101", "quantity": -1, "price": 10}],
    }
    assert client.post("/api/orders", json=bad).status_code == 422


def test_create_order_unknown_warehouse(client):
    payload = {**VALID_ORDER, "order_id": "ORD1003", "warehouse": "NOPE"}
    response = client.post("/api/orders", json=payload)
    assert response.status_code == 422
    assert "Unknown warehouse" in response.json()["detail"]


def test_duplicate_order_rejected(client):
    assert client.post("/api/orders", json=VALID_ORDER).status_code == 201
    response = client.post("/api/orders", json=VALID_ORDER)
    assert response.status_code == 409


def test_get_and_list_orders(client):
    client.post("/api/orders", json=VALID_ORDER)
    one = client.get("/api/orders/ORD1001")
    assert one.status_code == 200
    assert one.json()["order_id"] == "ORD1001"

    listed = client.get("/api/orders")
    assert listed.status_code == 200
    assert listed.json()["total"] == 1


def test_get_missing_order(client):
    assert client.get("/api/orders/MISSING").status_code == 404
