"""
Customer Management API-First Service (FastAPI).
Demonstrates:
- OpenAPI & AsyncAPI JSON contracts referencing a shared JSON Schema
- Inbound & Outbound payload validation against JSON Schema contracts
- RESTful CRUD with ETag / If-Match optimistic locking (412 Precondition Failed)
- Kafka domain events (`customers.events`), import & sync commands (`customers.commands` -> `customers.data`)
"""

import logging
import threading
import uuid
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Header, HTTPException, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse

from app.contracts import (
    ASYNCAPI_SPEC,
    CUSTOMER_SCHEMA,
    OPENAPI_SPEC,
    ContractValidationError,
    validate_customer_output,
    validate_rest_create_input,
)
from app.db import CustomerRow, SessionLocal, init_db
from app.kafka_worker import publish_customer_event, start_command_consumer

logging.basicConfig(level=logging.INFO)
_stop_event = threading.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    with SessionLocal() as db:
        if db.get(CustomerRow, "cust-42") is None:
            db.add(
                CustomerRow(
                    id="cust-42",
                    name="Alice Miller",
                    email="alice.miller@example.com",
                    status="active",
                    tier="gold",
                    loyalty_points=1250,
                    version=1,
                )
            )
            db.commit()
    start_command_consumer(_stop_event)
    yield
    _stop_event.set()


app = FastAPI(
    title="Customer Management API",
    version="1.0.0",
    lifespan=lifespan,
)


def _inline_customer_refs(obj: Any) -> Any:
    """Recursively inline ./schemas/customer.schema.json $ref for browser UIs."""
    if isinstance(obj, dict):
        if obj.get("$ref") == "./schemas/customer.schema.json":
            return {k: v for k, v in CUSTOMER_SCHEMA.items() if k not in ("$schema", "$id")}
        return {k: _inline_customer_refs(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_inline_customer_refs(item) for item in obj]
    return obj


app.openapi = lambda: _inline_customer_refs(OPENAPI_SPEC)


@app.get("/asyncapi.json", include_in_schema=False)
def get_asyncapi_spec() -> Dict[str, Any]:
    return _inline_customer_refs(ASYNCAPI_SPEC)


@app.get("/asyncapi", response_class=HTMLResponse, include_in_schema=False)
def asyncapi_ui() -> str:
    import json
    spec_json = json.dumps(_inline_customer_refs(ASYNCAPI_SPEC))
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>Customer Events &amp; Commands — AsyncAPI UI</title>
  <link rel="stylesheet" href="https://unpkg.com/@asyncapi/react-component@2.3.0/styles/default.min.css" />
</head>
<body style="margin: 0; font-family: sans-serif;">
  <div id="asyncapi"></div>
  <script src="https://unpkg.com/@asyncapi/react-component@2.3.0/browser/standalone/index.js"></script>
  <script>
    AsyncApiStandalone.render({{
      schema: {spec_json},
      config: {{ show: {{ sidebar: true }} }}
    }}, document.getElementById('asyncapi'));
  </script>
</body>
</html>"""


@app.get("/health")
def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/customers")
def list_customers() -> List[Dict[str, Any]]:
    with SessionLocal() as db:
        items = [row.to_dict() for row in db.query(CustomerRow).all()]
    for item in items:
        validate_customer_output(item)
    return items


@app.post("/api/v1/customers", status_code=status.HTTP_201_CREATED)
async def create_customer(request: Request, response: Response) -> Dict[str, Any]:
    body = await request.json()
    try:
        validate_rest_create_input(body)
    except ContractValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    customer_id = f"cust-{uuid.uuid4().hex[:8]}"
    row = CustomerRow(
        id=customer_id,
        name=body["name"],
        email=body["email"],
        status=body["status"],
        tier=body["tier"],
        loyalty_points=body["loyaltyPoints"],
        version=1,
    )
    with SessionLocal() as db:
        db.add(row)
        db.commit()
        db.refresh(row)
        result = row.to_dict()

    validate_customer_output(result)
    publish_customer_event("CustomerCreated", customer_id, result)
    response.headers["ETag"] = f'"{result["version"]}"'
    return result


@app.get("/api/v1/customers/{customer_id}")
def get_customer(customer_id: str, response: Response) -> Dict[str, Any]:
    with SessionLocal() as db:
        row = db.get(CustomerRow, customer_id)
        if not row:
            raise HTTPException(status_code=404, detail="Customer not found")
        result = row.to_dict()

    validate_customer_output(result)
    response.headers["ETag"] = f'"{result["version"]}"'
    return result


@app.put("/api/v1/customers/{customer_id}")
async def replace_customer(
    customer_id: str,
    request: Request,
    response: Response,
    if_match: Optional[str] = Header(default=None, alias="If-Match"),
) -> Dict[str, Any]:
    body = await request.json()
    try:
        validate_rest_create_input(body)
    except ContractValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    with SessionLocal() as db:
        row = db.get(CustomerRow, customer_id)
        if not row:
            raise HTTPException(status_code=404, detail="Customer not found")

        expected_etag = f'"{row.version}"'
        if if_match is not None and if_match != expected_etag:
            return JSONResponse(
                status_code=status.HTTP_412_PRECONDITION_FAILED,
                content={"detail": f"ETag mismatch: expected {expected_etag}, got {if_match}"},
            )

        row.name = body["name"]
        row.email = body["email"]
        row.status = body["status"]
        row.tier = body["tier"]
        row.loyalty_points = body["loyaltyPoints"]
        row.version += 1
        db.commit()
        db.refresh(row)
        result = row.to_dict()

    validate_customer_output(result)
    publish_customer_event("CustomerUpdated", customer_id, result)
    response.headers["ETag"] = f'"{result["version"]}"'
    return result


@app.delete("/api/v1/customers/{customer_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_customer(customer_id: str) -> Response:
    with SessionLocal() as db:
        row = db.get(CustomerRow, customer_id)
        if not row:
            raise HTTPException(status_code=404, detail="Customer not found")
        db.delete(row)
        db.commit()

    publish_customer_event("CustomerDeleted", customer_id, None)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
