"""
producer/website_event_producer.py

Produces website interaction events to the `website-events` Kafka topic.
Key  = user_id (or session_id for anonymous) → guarantees partition affinity
       so all events from one user land on the same partition and arrive ordered.
Value = Avro-encoded WebsiteEvent (registered in Confluent Schema Registry).

Usage:
    python -m producer.website_event_producer          # run forever (simulation mode)
    python -m producer.website_event_producer --once   # send one batch and exit
"""
import argparse
import json
import logging
import os
import random
import signal
import time
import uuid
from pathlib import Path
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from config.admin import provision_topics
from config.settings import (
    SCHEMA_REGISTRY_CONFIG,
    TOPIC_WEBSITE_EVENTS,
    get_kafka_producer_config,
)

logger = logging.getLogger(__name__)

# ─── Schema loading ────────────────────────────────────────────────────────────

SCHEMA_PATH = Path(__file__).parent.parent / "schemas" / "website_event.avsc"


def _load_schema() -> str:
    return SCHEMA_PATH.read_text()


# ─── Event factories ──────────────────────────────────────────────────────────

PRODUCT_IDS = [f"prod-{i:04d}" for i in range(1, 201)]
SKUS = [f"SKU-{i:06d}" for i in range(1, 201)]
CATEGORIES = ["electronics", "fashion", "home", "sports", "beauty"]
QUERIES = [
    "wireless headphones", "running shoes", "coffee maker",
    "yoga mat", "laptop stand", "bluetooth speaker", "winter jacket",
]


def _make_search_event(session_id: str, user_id: Optional[str]) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "search",
        "event_timestamp": int(time.time() * 1000),
        "user_id": user_id,
        "session_id": session_id,
        "device_fingerprint": f"fp-{session_id[:8]}",
        "product_id": None,
        "sku": None,
        "quantity": None,
        "price": None,
        "search_query": random.choice(QUERIES),
        "search_filters": {
            "category": random.choice(CATEGORIES),
            "price_max": str(random.choice([50, 100, 200, 500])),
        },
        "page_url": "https://shop.example.com/search",
        "referrer_url": random.choice(["https://google.com", "https://instagram.com", None]),
        "user_agent": "Mozilla/5.0 (simulation)",
        "ip_address": f"10.0.{random.randint(0,255)}.{random.randint(1,254)}",
    }


def _make_page_view_event(session_id: str, user_id: Optional[str]) -> dict:
    idx = random.randint(0, len(PRODUCT_IDS) - 1)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "page_view",
        "event_timestamp": int(time.time() * 1000),
        "user_id": user_id,
        "session_id": session_id,
        "device_fingerprint": f"fp-{session_id[:8]}",
        "product_id": PRODUCT_IDS[idx],
        "sku": SKUS[idx],
        "quantity": None,
        "price": None,
        "search_query": None,
        "search_filters": {},
        "page_url": f"https://shop.example.com/product/{PRODUCT_IDS[idx]}",
        "referrer_url": "https://shop.example.com/search",
        "user_agent": "Mozilla/5.0 (simulation)",
        "ip_address": f"10.0.{random.randint(0,255)}.{random.randint(1,254)}",
    }


def _make_add_to_cart_event(session_id: str, user_id: Optional[str]) -> dict:
    idx = random.randint(0, len(PRODUCT_IDS) - 1)
    price = round(random.uniform(9.99, 499.99), 2)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "add_to_cart",
        "event_timestamp": int(time.time() * 1000),
        "user_id": user_id,
        "session_id": session_id,
        "device_fingerprint": f"fp-{session_id[:8]}",
        "product_id": PRODUCT_IDS[idx],
        "sku": SKUS[idx],
        "quantity": random.randint(1, 4),
        "price": price,
        "search_query": None,
        "search_filters": {},
        "page_url": f"https://shop.example.com/product/{PRODUCT_IDS[idx]}",
        "referrer_url": None,
        "user_agent": "Mozilla/5.0 (simulation)",
        "ip_address": f"10.0.{random.randint(0,255)}.{random.randint(1,254)}",
    }


EVENT_FACTORIES = [
    (_make_search_event, 0.40),       # 40% searches
    (_make_page_view_event, 0.45),    # 45% PDP views
    (_make_add_to_cart_event, 0.15),  # 15% add-to-cart
]


def _random_event(session_id: str, user_id: Optional[str]) -> dict:
    factories, weights = zip(*EVENT_FACTORIES)
    [factory] = random.choices(factories, weights=weights, k=1)
    return factory(session_id, user_id)


# ─── Delivery callback ────────────────────────────────────────────────────────

def _delivery_report(err, msg):
    if err:
        logger.error("Delivery failed | topic=%s partition=%s offset=%s error=%s",
                     msg.topic(), msg.partition(), msg.offset(), err)
    else:
        logger.debug("Delivered | topic=%s partition=%d offset=%d key=%s",
                     msg.topic(), msg.partition(), msg.offset(),
                     msg.key().decode() if msg.key() else None)


# ─── Producer class ───────────────────────────────────────────────────────────

class WebsiteEventProducer:
    def __init__(self):
        schema_registry_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
        self._serializer = AvroSerializer(
            schema_registry_client,
            _load_schema(),
            conf={"auto.register.schemas": True},
        )
        self._producer = Producer(get_kafka_producer_config())
        self._topic = TOPIC_WEBSITE_EVENTS
        logger.info("WebsiteEventProducer ready → topic=%s", self._topic)

    def send(self, event: dict) -> None:
        """
        Partition key = user_id if authenticated, else session_id.
        This keeps all events from one shopper on the same partition.
        """
        key = event.get("user_id") or event["session_id"]
        value_bytes = self._serializer(
            event,
            SerializationContext(self._topic, MessageField.VALUE),
        )
        self._producer.produce(
            topic=self._topic,
            key=key.encode("utf-8"),
            value=value_bytes,
            on_delivery=_delivery_report,
        )
        # Poll to trigger delivery callbacks without blocking
        self._producer.poll(0)

    def flush(self) -> None:
        pending = self._producer.flush(timeout=30)
        if pending:
            logger.warning("%d messages not delivered after flush", pending)

    def simulate_batch(self, n_sessions: int = 50) -> int:
        """
        Simulates n_sessions active shoppers each sending 1-5 events.
        Returns total events sent.
        """
        total = 0
        for _ in range(n_sessions):
            session_id = str(uuid.uuid4())
            user_id = str(uuid.uuid4()) if random.random() > 0.3 else None
            n_events = random.randint(1, 5)
            for _ in range(n_events):
                event = _random_event(session_id, user_id)
                self.send(event)
                total += 1
        self.flush()
        return total


# ─── Entrypoint ───────────────────────────────────────────────────────────────

def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    )

    parser = argparse.ArgumentParser(description="Website event producer")
    parser.add_argument("--once", action="store_true", help="Send one batch and exit")
    parser.add_argument("--interval", type=float, default=2.0,
                        help="Seconds between simulation batches (default: 2)")
    parser.add_argument("--sessions", type=int, default=50,
                        help="Simulated active sessions per batch (default: 50)")
    args = parser.parse_args()

    provision_topics()

    producer = WebsiteEventProducer()
    sent_total = 0

    def _shutdown(signum, frame):
        logger.info("Shutting down — flushing %d queued messages…", producer._producer.len())
        producer.flush()
        logger.info("Done. Total events sent: %d", sent_total)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    if args.once:
        sent = producer.simulate_batch(args.sessions)
        logger.info("Sent %d events (one-shot mode)", sent)
        return

    logger.info("Starting continuous simulation — %d sessions / %.1fs interval",
                args.sessions, args.interval)
    while True:
        sent = producer.simulate_batch(args.sessions)
        sent_total += sent
        logger.info("Batch sent: %d events | total: %d", sent, sent_total)
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
