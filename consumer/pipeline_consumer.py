"""
consumer/pipeline_consumer.py

Multi-topic consumer for smoke testing and local monitoring.
Subscribes to all three pipeline topics and logs a human-readable
summary of every message with lag metrics.

In production this role is fulfilled by the Databricks Structured
Streaming job (Layer 2). This consumer is for local validation only.

Usage:
    python -m consumer.pipeline_consumer
    python -m consumer.pipeline_consumer --topic website-events
"""
import argparse
import json
import logging
import os
import signal
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict

from confluent_kafka import Consumer, KafkaError, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

from config.settings import (
    SCHEMA_REGISTRY_CONFIG,
    TOPIC_WEBSITE_EVENTS,
    TOPIC_PRODUCT_CATALOG_CDC,
    TOPIC_USER_SESSIONS,
    get_kafka_consumer_config,
)

logger = logging.getLogger(__name__)


def _load_schema(filename: str) -> str:
    path = Path(__file__).parent.parent / "schemas" / filename
    return path.read_text()


class PipelineConsumer:
    """
    Avro-deserializing consumer with per-partition lag tracking
    and a rolling statistics window.
    """

    TOPIC_SCHEMA_MAP = {
        TOPIC_WEBSITE_EVENTS:      "website_event.avsc",
        TOPIC_PRODUCT_CATALOG_CDC: "product_catalog_cdc.avsc",
        TOPIC_USER_SESSIONS:       "user_session.avsc",
    }

    def __init__(self, topics: list[str], group_id: str = "pipeline-monitor"):
        src_client = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
        self._deserializers: Dict[str, AvroDeserializer] = {}
        for topic in topics:
            schema_file = self.TOPIC_SCHEMA_MAP[topic]
            self._deserializers[topic] = AvroDeserializer(
                src_client,
                _load_schema(schema_file),
            )

        self._consumer = Consumer(get_kafka_consumer_config(group_id))
        self._consumer.subscribe(topics)
        self._topics = topics
        self._running = True
        self._stats: Dict[str, int] = defaultdict(int)
        self._last_report = time.time()
        logger.info("Consumer subscribed to: %s", topics)

    def _deserialize(self, topic: str, raw: bytes) -> dict:
        ctx = SerializationContext(topic, MessageField.VALUE)
        return self._deserializers[topic](raw, ctx)

    def _handle_message(self, msg: Message) -> None:
        topic = msg.topic()
        try:
            record = self._deserialize(topic, msg.value())
        except Exception as exc:
            logger.error("Deserialization error | topic=%s partition=%d offset=%d: %s",
                         topic, msg.partition(), msg.offset(), exc)
            return

        self._stats[topic] += 1

        # Per-topic summary log
        if topic == TOPIC_WEBSITE_EVENTS:
            logger.info(
                "[website-events] p=%d off=%d | type=%-18s user=%s session=%s",
                msg.partition(), msg.offset(),
                record.get("event_type"),
                (record.get("user_id") or "anon")[:8],
                record.get("session_id", "")[:8],
            )
        elif topic == TOPIC_PRODUCT_CATALOG_CDC:
            after = record.get("after") or {}
            before = record.get("before") or {}
            if isinstance(after, str):
                after = {}
            if isinstance(before, str):
                before = {}
            product_id = after.get("product_id") or before.get("product_id") or "?"
            logger.info(
                "[catalog-cdc   ] p=%d off=%d | op=%s product=%-12s price=%s stock=%s",
                msg.partition(), msg.offset(),
                record.get("op"),
                product_id,
                after.get("price", "-"),
                after.get("stock_qty", "-"),
            )
        elif topic == TOPIC_USER_SESSIONS:
            logger.info(
                "[user-sessions ] p=%d off=%d | state=%-8s session=%s country=%s",
                msg.partition(), msg.offset(),
                record.get("session_state"),
                record.get("session_id", "")[:8],
                record.get("geo_country", "?"),
            )

    def _maybe_report_stats(self) -> None:
        now = time.time()
        if now - self._last_report >= 30:
            total = sum(self._stats.values())
            logger.info(
                "─── Stats (last 30s) | total=%d | %s",
                total,
                " | ".join(f"{t.split('-')[0]}={c}" for t, c in self._stats.items()),
            )
            self._stats.clear()
            self._last_report = now

    def run(self, poll_timeout: float = 1.0) -> None:
        logger.info("Starting consumer loop — Ctrl+C to stop")
        try:
            while self._running:
                msg = self._consumer.poll(poll_timeout)
                if msg is None:
                    self._maybe_report_stats()
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug("End of partition: %s [%d]", msg.topic(), msg.partition())
                    else:
                        logger.error("Consumer error: %s", msg.error())
                    continue
                self._handle_message(msg)
                # Manual offset commit after successful processing
                self._consumer.commit(message=msg, asynchronous=True)
                self._maybe_report_stats()
        finally:
            logger.info("Closing consumer…")
            self._consumer.close()

    def stop(self) -> None:
        self._running = False


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    )
    parser = argparse.ArgumentParser(description="Pipeline consumer / monitor")
    parser.add_argument(
        "--topic",
        choices=[TOPIC_WEBSITE_EVENTS, TOPIC_PRODUCT_CATALOG_CDC, TOPIC_USER_SESSIONS],
        help="Subscribe to a single topic (default: all three)",
    )
    parser.add_argument("--group", default="pipeline-monitor")
    args = parser.parse_args()

    topics = (
        [args.topic] if args.topic
        else [TOPIC_WEBSITE_EVENTS, TOPIC_PRODUCT_CATALOG_CDC, TOPIC_USER_SESSIONS]
    )

    consumer = PipelineConsumer(topics, group_id=args.group)

    def _shutdown(s, f):
        consumer.stop()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    consumer.run()


if __name__ == "__main__":
    main()
