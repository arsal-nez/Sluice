# Sample consumers

Two independent example consumers that read the gateway's per-resource Kafka topics
and print each event as structured JSON. They prove the stream is genuinely polyglot —
a downstream team consumes Webex/Meraki events with no Webex-specific code, just Kafka.

Both subscribe by regex to the **main** topics `^(webex|meraki)\.[a-z0-9_]+$`, which
excludes the `*.retry.*` and `*.DLQ` topics.

## Run with the stack (recommended)

```bash
docker compose -f docker-compose.yml -f docker-compose.consumers.yml up --build
```

Then send a webhook (see the root README) and watch both consumers log the event.

## Run on the host

Point the consumer at the broker's EXTERNAL listener (`localhost:29092`).

Python:

```bash
cd consumers/python
pip install -r requirements.txt
KAFKA_BOOTSTRAP=localhost:29092 python -u consumer.py
```

Node (TypeScript):

```bash
cd consumers/node
npm install
KAFKA_BOOTSTRAP=localhost:29092 npm start
```

## What they emit

```json
{"consumer":"python","topic":"webex.messages","partition":0,"offset":0,
 "key":"msg-123","resource":"messages","event":"created","resourceId":"msg-123"}
```

Each consumer uses its own Kafka consumer group, so they receive the full stream
independently (fan-out) — and each is safe to restart: offsets replay from Kafka and
the gateway's idempotency guarantees prevent duplicate side-effects.
