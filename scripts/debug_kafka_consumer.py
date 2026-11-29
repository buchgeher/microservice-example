"""
Standalone Kafka Debug Consumer for classroom demos.
Subscribes to all Customer topics (`customers.events`, `customers.commands`, `customers.data`)
and prints every incoming message as a formatted debug log to the console.

Usage:
  python scripts/debug_kafka_consumer.py
"""

import json
import os
from kafka import KafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TOPICS = ["customers.events", "customers.commands", "customers.commands.dlq", "customers.data"]


def main() -> None:
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=BOOTSTRAP,
        api_version=(3, 9, 0),
        group_id="debug-console-consumer",
        auto_offset_reset="earliest",
    )
    print(f"[DEBUG CONSUMER] Listening on topics {TOPICS} @ {BOOTSTRAP} (Ctrl+C to stop)...")
    try:
        for msg in consumer:
            key = msg.key.decode("utf-8") if msg.key else None
            try:
                value = json.loads(msg.value.decode("utf-8"))
                formatted = json.dumps(value, indent=2)
            except Exception:
                formatted = msg.value.decode("utf-8", errors="replace")
            print(
                f"\n[DEBUG] topic={msg.topic} partition={msg.partition} "
                f"offset={msg.offset} key={key}\n{formatted}"
            )
    except KeyboardInterrupt:
        print("\n[DEBUG CONSUMER] Stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
