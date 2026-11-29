"""
Kafka producer and background command consumer.
- Publishes validated domain events to `customers.events`
- Consumes & validates commands from `customers.commands`:
  - `ImportCustomer`: upserts customer into DB
  - `SyncCustomers`: streams all customers to `customers.data`
"""

import json
import logging
import os
import threading
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from kafka import KafkaConsumer, KafkaProducer

from app.contracts import (
    ContractValidationError,
    validate_async_command,
    validate_async_data_event,
    validate_async_event,
)
from app.db import CustomerRow, SessionLocal

logger = logging.getLogger("kafka_worker")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
EVENTS_TOPIC = "customers.events"
COMMANDS_TOPIC = "customers.commands"
COMMANDS_DLQ_TOPIC = "customers.commands.dlq"
DATA_TOPIC = "customers.data"

_producer: Optional[KafkaProducer] = None


def get_producer() -> Optional[KafkaProducer]:
    global _producer
    if _producer is None:
        try:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                api_version=(3, 9, 0),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except Exception as exc:
            logger.warning("Kafka producer unavailable (%s); events will not be sent.", exc)
            return None
    return _producer


def publish_customer_event(
    event_type: str, customer_id: str, customer_payload: Optional[Dict[str, Any]]
) -> None:
    event = {
        "eventType": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "customerId": customer_id,
        "payload": customer_payload,
    }
    validate_async_event(event)
    producer = get_producer()
    if producer:
        producer.send(EVENTS_TOPIC, key=customer_id, value=event)
        producer.flush()
        logger.info("Published %s for customer=%s to %s", event_type, customer_id, EVENTS_TOPIC)


def publish_customer_data_event(customer_payload: Dict[str, Any]) -> None:
    event = {
        "eventType": "CustomerDataSnapshot",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "customer": customer_payload,
    }
    validate_async_data_event(event)
    producer = get_producer()
    if producer:
        producer.send(DATA_TOPIC, key=customer_payload["id"], value=event)


def _send_to_dlq(raw_value: bytes, error_reason: str) -> None:
    dlq_record = {
        "originalTopic": COMMANDS_TOPIC,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "error": error_reason,
        "rawPayload": raw_value.decode("utf-8", errors="replace"),
    }
    producer = get_producer()
    if producer:
        producer.send(COMMANDS_DLQ_TOPIC, value=dlq_record)
        producer.flush()
        logger.warning("Routed invalid message to DLQ %s: %s", COMMANDS_DLQ_TOPIC, error_reason)


def _handle_command(raw_value: bytes) -> None:
    try:
        payload = json.loads(raw_value.decode("utf-8"))
        cmd_type = validate_async_command(payload)
    except (json.JSONDecodeError, ContractValidationError) as exc:
        logger.error("Rejected invalid command on %s: %s", COMMANDS_TOPIC, exc)
        _send_to_dlq(raw_value, str(exc))
        return

    with SessionLocal() as db:
        if cmd_type == "ImportCustomer":
            c = payload["customer"]
            existing = db.get(CustomerRow, c["id"])
            if existing:
                existing.name = c["name"]
                existing.email = c["email"]
                existing.status = c["status"]
                existing.tier = c["tier"]
                existing.loyalty_points = c["loyaltyPoints"]
                existing.version = c["version"]
            else:
                db.add(
                    CustomerRow(
                        id=c["id"],
                        name=c["name"],
                        email=c["email"],
                        status=c["status"],
                        tier=c["tier"],
                        loyalty_points=c["loyaltyPoints"],
                        version=c["version"],
                    )
                )
            db.commit()
            logger.info("Imported customer=%s via %s", c["id"], COMMANDS_TOPIC)

        elif cmd_type == "SyncCustomers":
            rows = db.query(CustomerRow).all()
            producer = get_producer()
            for row in rows:
                publish_customer_data_event(row.to_dict())
            if producer:
                producer.flush()
            logger.info("Streamed %d customers to %s", len(rows), DATA_TOPIC)


def start_command_consumer(stop_event: threading.Event) -> threading.Thread:
    def _run() -> None:
        try:
            consumer = KafkaConsumer(
                COMMANDS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                api_version=(3, 9, 0),
                group_id="customer-service-commands",
                auto_offset_reset="earliest",
                consumer_timeout_ms=1000,
            )
        except Exception as exc:
            logger.warning("Kafka consumer unavailable (%s); command listener disabled.", exc)
            return

        logger.info("Listening for commands on topic %s...", COMMANDS_TOPIC)
        while not stop_event.is_set():
            for msg in consumer:
                if stop_event.is_set():
                    break
                _handle_command(msg.value)
        consumer.close()

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    return thread
