"""Sample event dictionaries for the JSON messaging exercise."""

from datetime import datetime, timezone
from uuid import uuid4


def _timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def user_signup_event(user_id: str, email: str, name: str) -> dict:
    return {
        "event_type": "user_signup",
        "event_id": str(uuid4()),
        "timestamp": _timestamp(),
        "user": {
            "user_id": user_id,
            "email": email,
            "name": name,
        },
    }


def user_login_event(user_id: str, ip_address: str, device: str) -> dict:
    return {
        "event_type": "user_login",
        "event_id": str(uuid4()),
        "timestamp": _timestamp(),
        "user": {
            "user_id": user_id,
        },
        "session": {
            "ip_address": ip_address,
            "device": device,
        },
    }


def order_created_event(
    order_id: str,
    user_id: str,
    items: list[dict],
    total_amount: float,
    currency: str = "USD",
) -> dict:
    return {
        "event_type": "order_created",
        "event_id": str(uuid4()),
        "timestamp": _timestamp(),
        "order": {
            "order_id": order_id,
            "user_id": user_id,
            "items": items,
            "total_amount": total_amount,
            "currency": currency,
        },
    }


SAMPLE_EVENTS = [
    user_signup_event("u-1001", "alice@example.com", "Alice Johnson"),
    user_login_event("u-1001", "192.168.1.10", "Chrome on Windows"),
    order_created_event(
        order_id="ord-5001",
        user_id="u-1001",
        items=[
            {"product_id": "p-01", "name": "Wireless Mouse", "quantity": 1, "price": 29.99},
            {"product_id": "p-02", "name": "USB-C Hub", "quantity": 2, "price": 45.00},
        ],
        total_amount=119.99,
    ),
    user_signup_event("u-1002", "bob@example.com", "Bob Smith"),
    user_login_event("u-1002", "10.0.0.5", "Safari on macOS"),
    order_created_event(
        order_id="ord-5002",
        user_id="u-1002",
        items=[
            {"product_id": "p-03", "name": "Mechanical Keyboard", "quantity": 1, "price": 89.99},
        ],
        total_amount=89.99,
    ),
]
