# Send JSON Messages

**Data-Study Day 32 — Topic 7: Kafka Producer & Consumer System**

Work with structured event data using Python dictionaries, JSON serialization, and Apache Kafka.

## Goal

- Learn JSON fundamentals
- Create Python dictionaries and convert them to JSON
- Send JSON events through Kafka
- Parse JSON inside a consumer and display formatted output
- Test multiple event types

## Event Types

| Event         | `event_type`     |
|---------------|------------------|
| User Signup   | `user_signup`    |
| User Login    | `user_login`     |
| Order Created | `order_created`  |

## Project Structure

```
├── consumer.py       # Consumes and formats JSON events
├── producer.py       # Publishes JSON events to Kafka
├── events.py         # Sample event dictionaries
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Prerequisites

- Python 3.10+
- Docker Desktop (for local Kafka)

## Setup

1. **Clone the repository**

   ```bash
   git clone https://github.com/techguydev45/Send-JSON-Messages.git
   cd Send-JSON-Messages
   ```

2. **Install dependencies**

   ```bash
   pip install -r requirements.txt
   ```

3. **Start Kafka**

   ```bash
   docker compose up -d
   ```

   Wait a few seconds for the broker to be ready.

## Run

Open two terminals.

**Terminal 1 — Consumer** (start first):

```bash
python consumer.py
```

**Terminal 2 — Producer**:

```bash
python producer.py
```

The consumer will receive each event, parse the JSON, and print human-readable output for each event type.

## Sample Output

Producer:

```
Sent user_signup | partition=0 offset=0
{
  "event_type": "user_signup",
  "event_id": "...",
  ...
}
```

Consumer:

```
[USER SIGNUP]
  Event ID : ...
  Time     : 2026-06-15T...
  User ID  : u-1001
  Name     : Alice Johnson
  Email    : alice@example.com
```

## Stop Kafka

```bash
docker compose down
```

## Expected Outcome

Students can exchange structured event data between a Kafka producer and consumer using JSON.
