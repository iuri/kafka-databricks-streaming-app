"""
config/settings.py
Central configuration for the Kafka pipeline.
Reads from environment variables; falls back to local-dev defaults.
"""
import os
from dataclasses import dataclass, field
from typing import Dict, Any


# ─── Topic Definitions ────────────────────────────────────────────────────────

TOPIC_WEBSITE_EVENTS = "website-events"          # 24 partitions
TOPIC_PRODUCT_CATALOG_CDC = "product-catalog-cdc"  # 6 partitions
TOPIC_USER_SESSIONS = "user-sessions"            # 12 partitions

TOPIC_CONFIGS: Dict[str, Dict[str, Any]] = {
    TOPIC_WEBSITE_EVENTS: {
        "num_partitions": 24,
        "replication_factor": int(os.getenv("KAFKA_REPLICATION_FACTOR", "1")),
        "config": {
            "retention.ms": str(7 * 24 * 60 * 60 * 1000),   # 7 days
            "cleanup.policy": "delete",
            "compression.type": "snappy",
            "min.insync.replicas": os.getenv("KAFKA_MIN_ISR", "1"),
        },
    },
    TOPIC_PRODUCT_CATALOG_CDC: {
        "num_partitions": 6,
        "replication_factor": int(os.getenv("KAFKA_REPLICATION_FACTOR", "1")),
        "config": {
            "retention.ms": str(7 * 24 * 60 * 60 * 1000),
            "cleanup.policy": "compact,delete",              # compact CDC topic
            "compression.type": "snappy",
            "min.insync.replicas": os.getenv("KAFKA_MIN_ISR", "1"),
        },
    },
    TOPIC_USER_SESSIONS: {
        "num_partitions": 12,
        "replication_factor": int(os.getenv("KAFKA_REPLICATION_FACTOR", "1")),
        "config": {
            "retention.ms": str(7 * 24 * 60 * 60 * 1000),
            "cleanup.policy": "delete",
            "compression.type": "snappy",
            "min.insync.replicas": os.getenv("KAFKA_MIN_ISR", "1"),
        },
    },
}


# ─── Kafka Bootstrap / Auth ───────────────────────────────────────────────────

def get_kafka_producer_config() -> Dict[str, Any]:
    """
    Returns confluent-kafka producer config.
    Switch between local dev (plaintext) and MSK/Confluent Cloud (SASL_SSL)
    by setting KAFKA_MODE=cloud.
    """
    mode = os.getenv("KAFKA_MODE", "local")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9093,kafka-3:9094")

    base: Dict[str, Any] = {
        "bootstrap.servers": bootstrap,
        "acks": "all",                        # strongest durability guarantee
        "enable.idempotence": True,            # exactly-once producer semantics
        "max.in.flight.requests.per.connection": 5,
        "retries": 5,
        "retry.backoff.ms": 200,
        "compression.type": "snappy",
        "linger.ms": 5,                        # small batching window
        "batch.size": 65536,                   # 64 KB
        "delivery.timeout.ms": 30000,
        "statistics.interval.ms": 10000,
    }

    if mode == "cloud":
        base.update({
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"],
        })

    return base


def get_kafka_consumer_config(group_id: str) -> Dict[str, Any]:
    mode = os.getenv("KAFKA_MODE", "local")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9093,kafka-3:9094")

    base: Dict[str, Any] = {
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,           # manual commit after processing
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 30000,
        "fetch.min.bytes": 1024,
        "fetch.wait.max.ms": 500,
        "statistics.interval.ms": 10000,
    }

    if mode == "cloud":
        base.update({
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"],
        })

    return base


# ─── Schema Registry ─────────────────────────────────────────────────────────

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMA_REGISTRY_CONFIG: Dict[str, str] = {"url": SCHEMA_REGISTRY_URL}
