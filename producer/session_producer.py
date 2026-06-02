"""
producer/session_producer.py

Emits user session lifecycle events to the `user-sessions` topic.
In production this is the session service itself calling produce()
directly; here we simulate a realistic mix of started/active/expired events.
"""
import logging
import os
import random
import signal
import time
import uuid
from pathlib import Path
from typing import Dict

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from config.admin import provision_topics
from config.settings import (
    SCHEMA_REGISTRY_CONFIG,
    TOPIC_USER_SESSIONS,
    get_kafka_producer_config,
)

logger = logging.getLogger(__name__)
SCHEMA_PATH = Path(__file__).parent.parent / "schemas" / "user_session.avsc"

DEVICE_TYPES = ["desktop", "mobile", "tablet"]
COUNTRIES = ["BR", "US", "GB", "DE", "FR", "AR", "MX"]
CITIES_BY_COUNTRY = {
    "BR": ["São Paulo", "Rio de Janeiro", "Salvador", "Curitiba"],
    "US": ["New York", "Los Angeles", "Chicago", "Houston"],
    "GB": ["London", "Manchester", "Birmingham"],
    "DE": ["Berlin", "Munich", "Hamburg"],
    "FR": ["Paris", "Lyon", "Marseille"],
    "AR": ["Buenos Aires", "Córdoba"],
    "MX": ["Mexico City", "Guadalajara"],
}
UTM_SOURCES = ["google", "instagram", "email", "direct", "facebook", None]
UTM_MEDIUMS = ["cpc", "organic", "social", "email", None]
UTM_CAMPAIGNS = ["summer_sale_2026", "retargeting_cart", "new_arrivals", None]


class SessionProducer:
    def __init__(self):
        src = SchemaRegistryClient(SCHEMA_REGISTRY_CONFIG)
        self._serializer = AvroSerializer(
            src,
            SCHEMA_PATH.read_text(),
            conf={"auto.register.schemas": True},
        )
        self._producer = Producer(get_kafka_producer_config())
        self._topic = TOPIC_USER_SESSIONS
        # in-flight sessions: session_id → session record
        self._active_sessions: Dict[str, dict] = {}
        logger.info("SessionProducer ready → topic=%s", self._topic)

    def _send(self, session: dict) -> None:
        value_bytes = self._serializer(
            session,
            SerializationContext(self._topic, MessageField.VALUE),
        )
        self._producer.produce(
            topic=self._topic,
            key=session["session_id"].encode("utf-8"),
            value=value_bytes,
            on_delivery=lambda err, msg: (
                logger.error("Session delivery failed: %s", err) if err
                else logger.debug("Session %s state=%s partition=%d",
                                  session["session_id"][:8], session["session_state"], msg.partition())
            ),
        )
        self._producer.poll(0)

    def start_session(self) -> str:
        country = random.choice(COUNTRIES)
        session_id = str(uuid.uuid4())
        now_ms = int(time.time() * 1000)
        record = {
            "session_id": session_id,
            "user_id": str(uuid.uuid4()) if random.random() > 0.35 else None,
            "session_state": "started",
            "started_at": now_ms,
            "last_activity_at": now_ms,
            "device_type": random.choice(DEVICE_TYPES),
            "geo_country": country,
            "geo_city": random.choice(CITIES_BY_COUNTRY.get(country, ["Unknown"])),
            "utm_source": random.choice(UTM_SOURCES),
            "utm_medium": random.choice(UTM_MEDIUMS),
            "utm_campaign": random.choice(UTM_CAMPAIGNS),
        }
        self._active_sessions[session_id] = record
        self._send(record)
        return session_id

    def touch_session(self, session_id: str) -> None:
        if session_id not in self._active_sessions:
            return
        record = self._active_sessions[session_id].copy()
        record["session_state"] = "active"
        record["last_activity_at"] = int(time.time() * 1000)
        self._active_sessions[session_id] = record
        self._send(record)

    def expire_session(self, session_id: str) -> None:
        record = self._active_sessions.pop(session_id, None)
        if not record:
            return
        record = record.copy()
        record["session_state"] = "expired"
        self._send(record)

    def simulate_tick(self, new_sessions: int = 5) -> dict:
        """
        One simulation tick:
        - Start `new_sessions` new sessions
        - Touch ~60% of active sessions
        - Expire ~10% of active sessions
        Returns event counts.
        """
        counts = {"started": 0, "active": 0, "expired": 0}
        for _ in range(new_sessions):
            self.start_session()
            counts["started"] += 1

        for sid in list(self._active_sessions.keys()):
            r = random.random()
            if r < 0.10:
                self.expire_session(sid)
                counts["expired"] += 1
            elif r < 0.70:
                self.touch_session(sid)
                counts["active"] += 1

        self._producer.flush(5)
        return counts

    @property
    def active_count(self) -> int:
        return len(self._active_sessions)


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
    )
    provision_topics()
    producer = SessionProducer()

    def _shutdown(s, f):
        producer._producer.flush(10)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    interval = float(os.getenv("SESSION_INTERVAL_SEC", "2"))
    logger.info("Simulating session lifecycle every %.1fs", interval)
    while True:
        counts = producer.simulate_tick(new_sessions=random.randint(3, 10))
        logger.info("Tick | active=%d new=%d touched=%d expired=%d",
                    producer.active_count, counts["started"], counts["active"], counts["expired"])
        time.sleep(interval)


if __name__ == "__main__":
    main()
