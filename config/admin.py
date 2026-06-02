"""
config/admin.py
Idempotent topic provisioning — safe to run on every container start.
"""
import logging
import time
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource, ConfigSource
from confluent_kafka import KafkaException

from config.settings import get_kafka_producer_config, TOPIC_CONFIGS

logger = logging.getLogger(__name__)


def _make_admin_client() -> AdminClient:
    cfg = get_kafka_producer_config()
    # AdminClient only needs bootstrap.servers + auth; strip producer-only keys
    admin_keys = {"bootstrap.servers", "security.protocol", "sasl.mechanism",
                  "sasl.username", "sasl.password"}
    return AdminClient({k: v for k, v in cfg.items() if k in admin_keys})


def provision_topics(retries: int = 10, delay: float = 5.0) -> None:
    """
    Creates all pipeline topics if they don't already exist.
    Retries to handle Kafka broker warm-up time in Docker Compose.
    """
    for attempt in range(1, retries + 1):
        try:
            admin = _make_admin_client()
            _ensure_topics(admin)
            logger.info("✅  All Kafka topics provisioned successfully.")
            return
        except KafkaException as exc:
            logger.warning("Attempt %d/%d — Kafka not ready yet: %s", attempt, retries, exc)
            if attempt == retries:
                raise
            time.sleep(delay)


def _ensure_topics(admin: AdminClient) -> None:
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_create = []

    for topic_name, spec in TOPIC_CONFIGS.items():
        if topic_name in existing:
            logger.info("Topic already exists: %s", topic_name)
        else:
            logger.info("Will create topic: %s  (partitions=%d)", topic_name, spec["num_partitions"])
            to_create.append(
                NewTopic(
                    topic=topic_name,
                    num_partitions=spec["num_partitions"],
                    replication_factor=spec["replication_factor"],
                    config=spec["config"],
                )
            )

    if not to_create:
        return

    futures = admin.create_topics(to_create)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Created topic: %s", topic)
        except KafkaException as exc:
            # TOPIC_ALREADY_EXISTS is code 36 — safe to ignore in concurrent starts
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                logger.debug("Topic race — already exists: %s", topic)
            else:
                raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    provision_topics()
