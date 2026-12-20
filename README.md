# Python-Based Order Integration Platform

[![CI](https://github.com/Sunil994923/python-order-integration-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Sunil994923/python-order-integration-platform/actions/workflows/ci.yml)

> 🧩 **One order, end to end** · [order-integration-hub](https://github.com/Sunil994923/order-integration-hub) → [camel-integration-patterns](https://github.com/Sunil994923/camel-integration-patterns) → **python-order-integration-platform** → [mysql-snowflake-pipeline](https://github.com/Sunil994923/mysql-snowflake-pipeline) → [ai-code-review-agent](https://github.com/Sunil994923/ai-code-review-agent) · [all projects](https://github.com/Sunil994923)

Personal **proof of concept (POC)** that demonstrates a lightweight, event-driven order integration flow using **Python**, **FastAPI**, **Apache Kafka**, and **SQLite**.

This repository is designed for a **zero-cost local setup** on a Windows laptop. It uses only free and open-source technologies. It does **not** require Docker, Kubernetes, cloud platforms (AWS/Azure/GCP), paid APIs, or a separately hosted PostgreSQL server.

> **Honesty note for interviews:** This is a local demonstration project with a **simulated warehouse (WMS) transformation/consumer**. It is **not** connected to a live WMS or JDE system and is **not** production-ready.

---

## Project overview and objectives

### Business scenario

An e-commerce client submits a customer order. The platform:

1. Validates the JSON payload
2. Transforms it into a warehouse-compatible JSON structure
3. Publishes an event to Kafka
4. Consumes the event asynchronously
5. Persists order status in SQLite
6. Retries temporary failures and routes exhausted/permanent failures to a Dead Letter Queue (DLQ)

### Objectives demonstrated

- REST API design with FastAPI + Swagger/OpenAPI
- Pydantic request validation
- Source-to-target JSON transformation
- Kafka producer and consumer
- Asynchronous processing
- Idempotent event handling
- Retry + DLQ patterns
- SQLite persistence and status tracking
- Structured logging with correlation IDs
- Automated tests with Pytest

---

## Architecture and end-to-end workflow

```
E-commerce client
        │
        ▼
 FastAPI (validate + transform)
        │
        ├─► SQLite  (order = PENDING)
        │
        ▼
 Kafka topic: orders.created
        │
        ▼
 Python consumer (simulated WMS processing)
        │
        ├─► success  → SQLite status = PROCESSED
        ├─► transient failure → retry (max attempts)
        └─► permanent / exhausted → Kafka orders.dlq + dead_letter_events
```

### Components

| Component | Responsibility |
|-----------|----------------|
| FastAPI API | Accept orders, validate, transform, publish events, expose status APIs |
| Transformation service | Map e-commerce JSON → simulated WMS JSON |
| Kafka producer | Publish `ORDER_CREATED` events (and DLQ events) |
| Kafka consumer | Process events, update status, retry, DLQ |
| SQLite | Persist orders, items, integration events, dead-letter records |
| Structured logs | Trace requests with correlation IDs across API and consumer |

---

## Technology stack

| Technology | Role | Cost |
|------------|------|------|
| Python 3 | Application language | Free |
| FastAPI + Uvicorn | REST API + Swagger UI | Free / OSS |
| Pydantic | Validation and typed models | Free / OSS |
| Apache Kafka (local single-node) | Async messaging | Free / OSS |
| Java runtime | Required by Kafka | Free |
| SQLite | Embedded database | Built into Python |
| SQLAlchemy | ORM / repository layer | Free / OSS |
| kafka-python | Kafka client | Free / OSS |
| Pytest + HTTPX | Automated tests | Free / OSS |
| Git / GitHub | Source control | Free |

**Explicitly avoided:** Docker, Kubernetes, AWS/Azure/GCP, paid APIs, PostgreSQL server, Grafana/cloud observability stacks.

---

## Complete folder structure

```
python-order-integration-platform/
├── app/
│   ├── main.py                 # FastAPI entrypoint
│   ├── consumer_main.py        # Kafka consumer process entrypoint
│   ├── api/                    # Route handlers + dependencies
│   ├── models/                 # Pydantic schemas
│   ├── services/               # Order orchestration, transformation, errors
│   ├── kafka/                  # Producer + consumer
│   ├── database/               # SQLAlchemy models, session, repository
│   ├── config/                 # Environment-based settings
│   └── utils/                  # Logging + correlation IDs
├── tests/                      # Unit/API/consumer tests (Kafka mocked)
├── scripts/
│   └── windows_kafka_setup.md  # Local Kafka notes for Windows
├── data/                       # SQLite DB file location (gitignored content)
├── logs/                       # Local logs folder (gitignored content)
├── .env.example                # Sample configuration (no secrets)
├── .gitignore
├── requirements.txt
├── pytest.ini
└── README.md
```

---

## Local Windows setup prerequisites

1. **Python 3.10+** (3.11–3.14 fine)
2. **Java 17+** (required to run Apache Kafka)
3. **Git**
4. **Apache Kafka** binary (local install; see `scripts/windows_kafka_setup.md`)
5. Optional: **DBeaver** (or any SQLite browser) to inspect `data/orders.db`
6. Optional: **VS Code**

No Docker Desktop, no cloud account, no paid license.

---

## Installation instructions

### 1. Clone the repository

```powershell
git clone https://github.com/Sunil994923/python-order-integration-platform.git
cd python-order-integration-platform
```

### 2. Create and activate a virtual environment

```powershell
py -m venv .venv
.\.venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure environment

```powershell
copy .env.example .env
```

Defaults target `localhost:9092` and `./data/orders.db`.

### 4. Install and start local Kafka

Follow `scripts/windows_kafka_setup.md` and create topics:

- `orders.created`
- `orders.dlq`

Keep the Kafka broker running.

---

## How to run the API

From the project root (venv active, Kafka running):

```powershell
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

- Swagger UI: http://127.0.0.1:8000/docs
- Health: http://127.0.0.1:8000/health

---

## How to run the Kafka consumer

Open a **second** terminal (venv active, Kafka running):

```powershell
python -m app.consumer_main
```

The consumer listens on `orders.created`, updates SQLite, retries transient failures, and publishes exhausted failures to `orders.dlq`.

---

## How to run tests

Automated tests use **in-memory SQLite** and a **fake Kafka producer**. They do **not** require a live Kafka broker.

```powershell
pytest -v
```

Covered areas:

- API validation and CRUD/status endpoints
- Warehouse JSON transformation
- Consumer success path
- Idempotent duplicate handling
- Retry behavior
- DLQ routing
- Reprocess endpoint for failed/DLQ orders

---

## APIs

| Method | Path | Purpose | Success |
|--------|------|---------|---------|
| `POST` | `/api/orders` | Create + enqueue order | `201` |
| `GET` | `/api/orders` | List orders | `200` |
| `GET` | `/api/orders/{order_id}` | Get order + status | `200` |
| `POST` | `/api/orders/{order_id}/reprocess` | Replay failed/DLQ order | `202` |
| `GET` | `/health` | Liveness/basic info | `200` |

Optional header: `X-Correlation-ID` (auto-generated when omitted).

---

## Sample API requests and responses

### Create order

```http
POST /api/orders
Content-Type: application/json

{
  "order_id": "ORD1001",
  "customer": "John",
  "warehouse": "BAROTA",
  "items": [
    { "sku": "SKU101", "quantity": 5, "price": 200.00 }
  ]
}
```

Example `201` response (truncated):

```json
{
  "order_id": "ORD1001",
  "customer": "John",
  "warehouse_code": "BAROTA",
  "warehouse_id": "80679",
  "status": "PENDING",
  "correlation_id": "...",
  "event_id": "evt-...",
  "wms_payload": {
    "document_type": "WAREHOUSE_ORDER",
    "external_reference": "ORD1001",
    "warehouse_id": "80679",
    "order_lines": [
      {
        "item_code": "SKU101",
        "ordered_quantity": 5,
        "unit_price": 200.0
      }
    ]
  },
  "items": [
    { "sku": "SKU101", "quantity": 5, "unit_price": 200.0 }
  ]
}
```

### Transformation mapping

| Source (e-commerce) | Target (simulated WMS) |
|---------------------|------------------------|
| `order_id` | `external_reference` |
| `warehouse` via config map (`BAROTA` → `80679`) | `warehouse_id` |
| `items[].sku` | `order_lines[].item_code` |
| `items[].quantity` | `order_lines[].ordered_quantity` |
| `items[].price` | `order_lines[].unit_price` |

Configured warehouse codes: `BAROTA`, `HYD01`, `BLR01` (see `.env.example`).

### Get status

```http
GET /api/orders/ORD1001
```

Statuses you may see: `PENDING`, `PROCESSING`, `PROCESSED`, `FAILED`, `DLQ`.

---

## Reliability concepts implemented in code

| Concept | Implementation |
|---------|----------------|
| API validation | Pydantic models + FastAPI 422 responses |
| Idempotency | Unique `order_id`; consumer skips already `PROCESSED` `event_id` |
| Retries | Transient errors republished with incremented `attempt` up to `MAX_PROCESSING_ATTEMPTS` (default 3) |
| DLQ | Exhausted/permanent failures → `orders.dlq` + `dead_letter_events` table |
| Correlation IDs | `X-Correlation-ID` carried into Kafka envelope and structured logs |
| Error classification | `TransientProcessingError` vs `PermanentProcessingError` |

### Demo failure switches (consumer)

Inside the WMS payload (for interview demos), you can force outcomes:

- `"force_transient_error": true` → retry path
- `"force_permanent_error": true` → immediate DLQ

These switches exist only to make reliability behavior easy to demonstrate locally.

---

## Database (SQLite)

File: `data/orders.db` (created at runtime)

Tables:

- `orders` — order header + status
- `order_items` — line items
- `integration_events` — event lifecycle / attempts
- `dead_letter_events` — permanently failed payloads + error details

Open the DB file with DBeaver (SQLite connection) during demos.

---

## Interview demonstration steps (5–10 minutes)

1. Start Kafka (local), then API, then consumer.
2. Open Swagger at `/docs`.
3. Submit a valid order (`ORD1001` / `BAROTA`).
4. Show validation by submitting an invalid payload (empty items / bad quantity).
5. Explain the transformed WMS JSON in the API response.
6. Point to producer/consumer logs (structured JSON with `correlation_id` / `event_id`).
7. Open `data/orders.db` in DBeaver and show the order row transitioning to `PROCESSED`.
8. Call `GET /api/orders/ORD1001` to show status via API.
9. Resubmit the same `order_id` → `409` conflict (API duplicate protection).
10. Demonstrate retry/DLQ using the force-error payload switches or by inspecting consumer logs + `dead_letter_events`.
11. Call `POST /api/orders/{order_id}/reprocess` for a DLQ order.
12. Run `pytest -v`.

---

## Troubleshooting

| Issue | What to check |
|-------|----------------|
| API cannot publish | Is Kafka running on `localhost:9092`? Are topics created? |
| Consumer idle | Is `python -m app.consumer_main` running? Same bootstrap servers in `.env`? |
| Order stuck in `PENDING` | Consumer not running, or processing error — check consumer terminal logs |
| `Unknown warehouse` | Use mapped codes: `BAROTA`, `HYD01`, `BLR01` |
| SQLite locked | Close extra DB browser write locks; ensure only one writer is active |
| Import / module errors | Activate `.venv` and run commands from the project root |

---

## Local verification status

| Area | Status in this repository |
|------|---------------------------|
| Source code for API, transform, Kafka producer/consumer, SQLite, retry/DLQ, logging | Implemented |
| Automated tests (mocked Kafka + in-memory SQLite) | Implemented |
| Live Windows Kafka broker install/start | **Not executed in this phase** — follow `scripts/windows_kafka_setup.md` on your machine |
| Live end-to-end demo against a real local broker | **Pending your local setup** |

Before an interview, complete the local Kafka install and run one full happy-path + one DLQ demo yourself.

---

## Known limitations

- Single-node local Kafka only
- No TLS / SASL / API authentication
- No transactional outbox (API persists then publishes; discussed as a future improvement)
- Simulated WMS only
- Not tuned for high throughput or production HA

---

## Future enhancements (optional)

- Transactional outbox pattern
- Metrics endpoint / Prometheus counters
- API key authentication for demos
- Additional warehouse mapping administration API

---

## License / usage

Personal portfolio POC. Use and adapt freely for learning and interview demonstration.
