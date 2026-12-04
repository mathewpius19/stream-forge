"""Publish a small, repeatable purchase-event fixture."""

import json
import os

from kafka import KafkaProducer


def sample_messages(prefix="order"):
    purchase = {
        "event_id": f"{prefix}-001", "customer_id": "customer-01",
        "event_time": "2026-06-01T12:30:00Z", "amount_cents": 1299, "currency": "USD",
    }
    second = {**purchase, "event_id": f"{prefix}-002", "event_time": "2026-06-02T09:00:00Z",
              "amount_cents": 450}
    return [
        json.dumps(purchase), json.dumps(second), json.dumps(purchase),
        json.dumps({**purchase, "event_id": f"{prefix}-003", "amount_cents": -5}),
        "{broken-json",
    ]


def publish(messages, brokers, topic):
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all", retries=5)
    try:
        for value in messages:
            metadata = producer.send(topic, value=value.encode("utf-8")).get(timeout=30)
            print(f"{metadata.topic}[{metadata.partition}] offset {metadata.offset}", flush=True)
    finally:
        producer.close(timeout=30)


if __name__ == "__main__":
    publish(sample_messages(), os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["KAFKA_TOPIC"])
