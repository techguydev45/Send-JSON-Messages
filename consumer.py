"""Kafka consumer that parses JSON events and displays formatted output."""

import json
import sys

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "json-events"
GROUP_ID = "json-events-consumer"


def format_user_signup(event: dict) -> str:
  user = event["user"]
  return (
    f"[USER SIGNUP]\n"
    f"  Event ID : {event['event_id']}\n"
    f"  Time     : {event['timestamp']}\n"
    f"  User ID  : {user['user_id']}\n"
    f"  Name     : {user['name']}\n"
    f"  Email    : {user['email']}"
  )


def format_user_login(event: dict) -> str:
  user = event["user"]
  session = event["session"]
  return (
    f"[USER LOGIN]\n"
    f"  Event ID : {event['event_id']}\n"
    f"  Time     : {event['timestamp']}\n"
    f"  User ID  : {user['user_id']}\n"
    f"  IP       : {session['ip_address']}\n"
    f"  Device   : {session['device']}"
  )


def format_order_created(event: dict) -> str:
  order = event["order"]
  lines = [
    "[ORDER CREATED]",
    f"  Event ID  : {event['event_id']}",
    f"  Time      : {event['timestamp']}",
    f"  Order ID  : {order['order_id']}",
    f"  User ID   : {order['user_id']}",
    "  Items:",
  ]
  for item in order["items"]:
    lines.append(
      f"    - {item['name']} x{item['quantity']} @ "
      f"{order['currency']} {item['price']:.2f}"
    )
  lines.append(f"  Total     : {order['currency']} {order['total_amount']:.2f}")
  return "\n".join(lines)


def format_event(event: dict) -> str:
  event_type = event.get("event_type", "unknown")

  formatters = {
    "user_signup": format_user_signup,
    "user_login": format_user_login,
    "order_created": format_order_created,
  }

  formatter = formatters.get(event_type)
  if formatter:
    return formatter(event)

  return f"[UNKNOWN EVENT]\n{json.dumps(event, indent=2)}"


def create_consumer() -> KafkaConsumer:
  return KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    key_deserializer=lambda raw: raw.decode("utf-8") if raw else None,
  )


def main() -> None:
  print(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
  try:
    consumer = create_consumer()
  except NoBrokersAvailable:
    print(
      "Error: Kafka broker not available.\n"
      "Start Kafka first: docker compose up -d",
      file=sys.stderr,
    )
    sys.exit(1)

  print(f"Listening on topic '{TOPIC}' (group: {GROUP_ID})")
  print("Press Ctrl+C to stop.\n")

  try:
    for message in consumer:
      event = message.value
      print("=" * 50)
      print(
        f"Received key={message.key} | "
        f"partition={message.partition} | "
        f"offset={message.offset}"
      )
      print(format_event(event))
      print()
  except KeyboardInterrupt:
    print("\nConsumer stopped.")
  finally:
    consumer.close()


if __name__ == "__main__":
  main()
