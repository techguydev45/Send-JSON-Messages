"""Kafka producer that sends structured JSON events."""

import json
import sys
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from events import SAMPLE_EVENTS

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "json-events"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
    )


def send_events(producer: KafkaProducer, events: list[dict]) -> None:
    for event in events:
        event_type = event["event_type"]
        key = event_type

        future = producer.send(TOPIC, key=key, value=event)
        record_metadata = future.get(timeout=10)

        print(
            f"Sent {event_type} | "
            f"partition={record_metadata.partition} "
            f"offset={record_metadata.offset}"
        )
        print(json.dumps(event, indent=2))
        print("-" * 50)
        time.sleep(0.5)

    producer.flush()


def main() -> None:
    print(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
    try:
        producer = create_producer()
    except NoBrokersAvailable:
        print(
            "Error: Kafka broker not available.\n"
            "Start Kafka first: docker compose up -d",
            file=sys.stderr,
        )
        sys.exit(1)

    print(f"Publishing {len(SAMPLE_EVENTS)} JSON events to topic '{TOPIC}'...\n")
    send_events(producer, SAMPLE_EVENTS)
    producer.close()
    print("All events sent successfully.")


if __name__ == "__main__":
  main()
