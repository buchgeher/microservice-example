# Python API-First Demo (FastAPI + OpenAPI + AsyncAPI + Kafka)

Reference microservice illustrating all core concepts of **Chapter 8a: APIs**:

- **API-First Contracts in JSON:**
  - [`specs/schemas/customer.schema.json`](specs/schemas/customer.schema.json) &mdash; Shared canonical `Customer` JSON Schema.
  - [`specs/openapi.json`](specs/openapi.json) &mdash; Synchronous REST API contract referencing the shared schema.
  - [`specs/asyncapi.json`](specs/asyncapi.json) &mdash; Asynchronous Kafka contract referencing the exact same shared schema.
- **Inbound & Outbound Contract Validation:** Every REST request/response and every Kafka command/event is validated at runtime against the JSON Schemas (`app/contracts.py`).
- **Optimistic Locking (`ETag` / `If-Match`):** Prevents lost updates on `PUT /api/v1/customers/{customerId}` (`412 Precondition Failed`).
- **Kafka Topics:**
  - `customers.events`: Streams `CustomerCreated`, `CustomerUpdated`, `CustomerDeleted` from REST operations.
  - `customers.commands`: Accepts `ImportCustomer` and `SyncCustomers` commands.
  - `customers.data`: Streams the full customer dataset as `CustomerDataSnapshot` events when `SyncCustomers` is received.

---

## 1. Start Everything with Docker Compose

```bash
docker compose up -d --build
```

Services started:
- **Customer Service (FastAPI):** http://localhost:8000/docs (Swagger UI)
- **PostgreSQL:** `localhost:5432` (`app` / `app`, db `customers`)
- **Apache Kafka:** `localhost:9092`
- **Kafbat UI:** http://localhost:9091
- **Microcks:** http://localhost:8080 (upload `specs/openapi.json` or `specs/asyncapi.json` to mock!)

---

## 2. Quick Test Commands

### Create a Customer (REST -> emits `CustomerCreated` on `customers.events`)
```bash
curl -i -X POST http://localhost:8000/api/v1/customers \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Alice Miller",
    "email": "alice.miller@example.com",
    "status": "active",
    "tier": "gold",
    "loyaltyPoints": 1250
  }'
```

### Trigger `SyncCustomers` Command (streams all records to `customers.data`)
Send this JSON to topic `customers.commands` via **Kafbat UI** (http://localhost:9091):
```json
{
  "commandType": "SyncCustomers"
}
```

### Start the Standalone Kafka Debug Consumer
To watch all messages across `customers.events`, `customers.commands`, and `customers.data` in your terminal:
```bash
python scripts/debug_kafka_consumer.py
```

### Trigger `ImportCustomer` Command
Send this JSON to topic `customers.commands` via **Kafbat UI**:
```json
{
  "commandType": "ImportCustomer",
  "customer": {
    "id": "cust-99",
    "name": "Bob Carter",
    "email": "bob.carter@example.com",
    "status": "active",
    "tier": "silver",
    "loyaltyPoints": 300,
    "version": 1
  }
}
```
