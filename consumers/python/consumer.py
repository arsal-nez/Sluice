"""
Sample Python consumer for Sluice (FR9).

Subscribes (by regex) to the gateway's main per-resource topics and prints each
event as structured JSON. Demonstrates that the stream is genuinely polyglot — a
third-party team can consume Webex/Meraki events without any Webex-specific code.

Env:
  KAFKA_BOOTSTRAP   broker list (default localhost:29092; kafka:9092 in compose)
  TOPIC_PATTERN     librdkafka topic regex (default main topics, excludes retry/DLQ)
  GROUP_ID          consumer group (default sample-python-consumer)
"""
import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaError

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
# A leading '^' makes librdkafka treat this as a regex subscription.
PATTERN = os.environ.get("TOPIC_PATTERN", r"^(webex|meraki)\.[a-z0-9_]+$")
GROUP = os.environ.get("GROUP_ID", "sample-python-consumer")

_running = True


def _stop(*_):
    global _running
    _running = False


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([PATTERN])
    print(f"[python] subscribed pattern={PATTERN} bootstrap={BOOTSTRAP}", flush=True)

    try:
        while _running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[python] error: {msg.error()}", file=sys.stderr, flush=True)
                continue

            value = msg.value().decode("utf-8") if msg.value() else "{}"
            try:
                env = json.loads(value)
            except json.JSONDecodeError:
                env = {}
            data = env.get("data") or {}
            print(json.dumps({
                "consumer": "python",
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key().decode("utf-8") if msg.key() else None,
                "resource": env.get("resource") or env.get("alertType"),
                "event": env.get("event"),
                "resourceId": data.get("id") or env.get("alertId"),
            }), flush=True)
    finally:
        consumer.close()
        print("[python] closed", flush=True)


if __name__ == "__main__":
    main()
