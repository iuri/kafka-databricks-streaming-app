"""
producer/catalog_cdc_producer.py

Simulates Debezium CDC events for the product catalog.
In production this is replaced by a real Debezium connector reading from
PostgreSQL/MySQL binlogs and writing to the `product-catalog-cdc` topic.

This simulator is useful for:
  - Local integration testing without a real DB
  - Load testing the Silver-layer MERGE INTO logic
  - Demonstrating snapshot (op=r) vs. incremental (op=c/u/d) modes
"""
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
    TOPIC_PRODUCT_CATALOG_CDC,
    get_kafka_producer_config,
)

logger = logging.getLogger(__name__)

SCHEMA_PATH = Path(__file__).parent.parent / "schemas" / "product_catalog_cdc.avsc"

CATEGORIES = ["electronics", "fashion", "home", "sports", "beauty"]
PRODUCT_NAMES = [
    "Wireless Headphones Pro", "Running Shoes X1", "Smart Coffee Maker",
    "Yoga Mat Premium", "Laptop Stand Adjustable", "BT Speaker 360",
    "Winter Jacket Slim", "Mechanical Keyboard TKL", "Standing Desk Pro",
    "Air Purifier HEPA",
]


def _make_product_record(product_id: str) -> dict:
    return {
        "product_id": product_id,
        "sku": f"SKU-{product_id[-6:]}",
        "name": random.choice(PRODUCT_NAMES),
        "category": random.choice(CATEGORIES),
        "price": round(random.uniform(9.99, 499.99), 2),
        "stock_qty": random.randint(0, 500),
        "is_active": random.random() > 0.05,
        "updated_at": int(time.time() * 1000),
    }


class CatalogCDCProducer:
    def __init__(self):
        src = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
        self._serializer = AvroSerializer(
            src,
            SCHEMA_PATH.read_text(),
            conf={"auto.register.schemas": True},
        )
        self._producer = Producer(get_kafka_producer_config())
        self._topic = TOPIC_PRODUCT_CATALOG_CDC
        # Track in-memory "current state" to generate realistic before/after
        self._catalog: dict[str, dict] = {}
        logger.info("CatalogCDCProducer ready → topic=%s", self._topic)

    def _send(self, op: str, before: Optional[dict], after: Optional[dict]) -> None:
        product_id = (after or before)["product_id"]
        envelope = {
            "op": op,
            "ts_ms": int(time.time() * 1000),
            "transaction_id": str(uuid.uuid4()),
            "before": before,
            "after": after,
        }
        value_bytes = self._serializer(
            envelope,
            SerializationContext(self._topic, MessageField.VALUE),
        )
        # Key = product_id → log-compaction keeps latest state per product
        self._producer.produce(
            topic=self._topic,
            key=product_id.encode("utf-8"),
            value=value_bytes,
            on_delivery=lambda err, msg: (
                logger.error("CDC delivery failed: %s", err) if err
                else logger.debug("CDC op=%s product=%s partition=%d", op, product_id, msg.partition())
            ),
        )
        self._producer.poll(0)

    def emit_snapshot(self, n_products: int = 50) -> None:
        """Emit op=r (read/snapshot) for n products — mirrors Debezium initial snapshot."""
        logger.info("Emitting snapshot for %d products…", n_products)
        for i in range(n_products):
            product_id = f"prod-{i:04d}"
            record = _make_product_record(product_id)
            self._catalog[product_id] = record
            self._send("r", before=None, after=record)
        self._producer.flush(30)
        logger.info("Snapshot complete.")

    def emit_change(self) -> str:
        """Emit a single random CDC change (create/update/delete) and return op."""
        op = random.choices(["c", "u", "d"], weights=[0.15, 0.75, 0.10])[0]

        if op == "c" or not self._catalog:
            product_id = f"prod-{random.randint(201, 9999):04d}"
            record = _make_product_record(product_id)
            self._catalog[product_id] = record
            self._send("c", before=None, after=record)

        elif op == "u":
            product_id = random.choice(list(self._catalog.keys()))
            before = self._catalog[product_id].copy()
            after = before.copy()
            # Simulate common update patterns
            change = random.choice(["price", "stock", "deactivate"])
            if change == "price":
                after["price"] = round(before["price"] * random.uniform(0.85, 1.15), 2)
            elif change == "stock":
                after["stock_qty"] = max(0, before["stock_qty"] + random.randint(-20, 50))
            else:
                after["is_active"] = False
            after["updated_at"] = int(time.time() * 1000)
            self._catalog[product_id] = after
            self._send("u", before=before, after=after)

        else:  # delete
            product_id = random.choice(list(self._catalog.keys()))
            before = self._catalog.pop(product_id)
            self._send("d", before=before, after=None)

        return op

    def flush(self) -> None:
        self._producer.flush(30)


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    )
    provision_topics()
    producer = CatalogCDCProducer()
    producer.emit_snapshot(n_products=100)

    def _shutdown(s, f):
        producer.flush()
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    interval = float(os.getenv("CDC_INTERVAL_SEC", "3"))
    logger.info("Emitting CDC changes every %.1fs — Ctrl+C to stop", interval)
    ops_counter: dict[str, int] = {"c": 0, "u": 0, "d": 0}
    while True:
        op = producer.emit_change()
        ops_counter[op] += 1
        producer.flush()
        logger.info("CDC change emitted | op=%s | totals=%s", op, ops_counter)
        time.sleep(interval)


if __name__ == "__main__":
    main()
