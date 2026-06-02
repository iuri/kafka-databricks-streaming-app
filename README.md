# Kafka Layer 1 — Shopper Intent Pipeline

Real-time Kafka infrastructure for the **last-minute shopper intent KPI**.
Three topics, three producers, Avro schemas, Schema Registry, 3-broker cluster, all in Docker.

---

## Architecture

```
Browser SDK / Mobile App
        │
        ▼  HTTP collector
┌───────────────────────────────────────────────────────────┐
│                  Kafka Cluster  (3 brokers)                │
│                                                           │
│  website-events      (24 partitions, key=user_id)         │
│  product-catalog-cdc  (6 partitions, key=product_id)      │
│  user-sessions       (12 partitions, key=session_id)      │
│                                                           │
│  Schema Registry → Avro / BACKWARD compatibility          │
└───────────────────────────────────────────────────────────┘
        │
        ▼  (Layer 2 — Databricks Structured Streaming)
```

---

## Project Structure

```
kafka-pipeline/
├── config/
│   ├── settings.py        # Kafka + Schema Registry config, topic specs
│   └── admin.py           # Idempotent topic provisioner
├── producer/
│   ├── website_event_producer.py   # search / page_view / add_to_cart events
│   ├── catalog_cdc_producer.py     # Debezium-style product catalog CDC
│   └── session_producer.py         # user session lifecycle events
├── consumer/
│   └── pipeline_consumer.py        # multi-topic monitor / smoke-test consumer
├── schemas/
│   ├── website_event.avsc
│   ├── product_catalog_cdc.avsc
│   └── user_session.avsc
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Quick Start

### 1. Start the full stack

```bash
docker compose up --build
```

Services that start:
| Container | Purpose | Port |
|---|---|---|
| `zookeeper` | ZK ensemble (single node for dev) | — |
| `kafka-1` | Broker 1 | 9092 |
| `kafka-2` | Broker 2 | 9093 |
| `kafka-3` | Broker 3 | 9094 |
| `schema-registry` | Confluent Schema Registry | 8081 |
| `kafka-ui` | Provectus Kafka UI | **8080** |
| `topic-provisioner` | Creates all 3 topics then exits | — |
| `website-event-producer` | Simulates shopper events | — |
| `catalog-cdc-producer` | Simulates DB CDC changes | — |
| `session-producer` | Simulates session lifecycle | — |
| `pipeline-monitor` | Multi-topic consumer / logger | — |

### 2. Inspect topics in Kafka UI

Open http://localhost:8080 — browse topics, messages, consumer groups, and schemas.

### 3. Watch live logs

```bash
# All producers + monitor
docker compose logs -f website-event-producer catalog-cdc-producer session-producer pipeline-monitor

# Just the monitor
docker compose logs -f pipeline-monitor
```

### 4. Tear down (keeps volumes)

```bash
docker compose down
```

### 5. Full reset (destroys all data)

```bash
docker compose down -v
```

---

## Topics

### `website-events` — 24 partitions
| Field | Value |
|---|---|
| Partitions | 24 |
| Partition key | `user_id` (authenticated) or `session_id` (anonymous) |
| Replication factor | 3 |
| Retention | 7 days |
| Compression | Snappy |
| Schema | `WebsiteEvent` Avro |

**Event types:** `search`, `page_view`, `add_to_cart`, `checkout_started`, `wishlist_add`

### `product-catalog-cdc` — 6 partitions
| Field | Value |
|---|---|
| Partitions | 6 |
| Partition key | `product_id` |
| Cleanup policy | `compact,delete` |
| Schema | `ProductCatalogCDC` Avro (Debezium envelope) |

**Operations:** `r` (snapshot), `c` (create), `u` (update), `d` (delete)

### `user-sessions` — 12 partitions
| Field | Value |
|---|---|
| Partitions | 12 |
| Partition key | `session_id` |
| Schema | `UserSession` Avro |

**States:** `started`, `active`, `expired`, `closed`

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka-1:9092,kafka-2:9093,kafka-3:9094` | Broker list |
| `KAFKA_MODE` | `local` | `local` = PLAINTEXT, `cloud` = SASL_SSL |
| `KAFKA_API_KEY` | — | Confluent Cloud / MSK API key (cloud mode only) |
| `KAFKA_API_SECRET` | — | Confluent Cloud / MSK API secret (cloud mode only) |
| `SCHEMA_REGISTRY_URL` | `http://schema-registry:8081` | Schema Registry endpoint |
| `KAFKA_REPLICATION_FACTOR` | `1` (local) / `3` (cloud) | Topic replication factor |
| `KAFKA_MIN_ISR` | `1` | `min.insync.replicas` |
| `LOG_LEVEL` | `INFO` | Python logging level |

---

## Migrating to Confluent Cloud or MSK

### Confluent Cloud

1. Create a cluster and note the bootstrap server.
2. Create an API key/secret with `DeveloperWrite` on all three topics.
3. Set environment variables:

```bash
export KAFKA_MODE=cloud
export KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
export KAFKA_API_KEY=YOUR_KEY
export KAFKA_API_SECRET=YOUR_SECRET
export SCHEMA_REGISTRY_URL=https://psrc-xxxxx.us-east-2.aws.confluent.cloud
export KAFKA_REPLICATION_FACTOR=3
export KAFKA_MIN_ISR=2
```

4. Run `python -m config.admin` once to provision topics.
5. Run producers directly: `python -m producer.website_event_producer`

### Amazon MSK (IAM auth)

Replace `SASL_SSL / PLAIN` in `settings.py` with the `OAUTHBEARER` / AWS MSK IAM section:

```python
# settings.py — MSK IAM auth addition
if mode == "msk":
    base.update({
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "OAUTHBEARER",
        "sasl.oauthbearer.config": "awsDebugCreds=true",
        "sasl.oauthbearer.token.endpoint.url": "https://...",
    })
```

Or use `aws-msk-iam-auth` library and set `sasl.mechanism=AWS_MSK_IAM`.

---

## Running Individually (without Docker)

```bash
pip install -r requirements.txt

# Provision topics
python -m config.admin

# Start producers
python -m producer.website_event_producer --sessions 50 --interval 2
python -m producer.catalog_cdc_producer
python -m producer.session_producer

# Monitor
python -m consumer.pipeline_consumer
```

---

## Schema Evolution

All schemas use `BACKWARD` compatibility — new consumers can read old messages.
Rules:
- Adding optional fields (with `default: null`) → safe
- Removing fields → safe (old consumers ignore unknown fields)  
- Changing types or renaming fields → requires `FULL` or `NONE` and a migration plan

Check compatibility before deploying:
```bash
curl -X POST http://localhost:8081/compatibility/subjects/website-events-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "<escaped avsc json>"}'
```

---

## What's Next — Layer 2

The Databricks Structured Streaming job (Layer 2) consumes these topics with:

```python
df = (spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "kafka-1:9092,kafka-2:9093,kafka-3:9094")
      .option("subscribe", "website-events,product-catalog-cdc,user-sessions")
      .option("startingOffsets", "latest")
      .option("maxOffsetsPerTrigger", 50000)
      .load())
```
