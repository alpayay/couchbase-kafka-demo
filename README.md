# Couchbase + Kafka CDC Demo

A self-contained showcase of **Change Data Capture (CDC)** using the official
**Couchbase Kafka Connector** — demonstrating both **Source** (Couchbase → Kafka via DCP)
and **Sink** (Kafka → Couchbase) patterns in a realistic order management scenario.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  ┌─────────────┐   DCP Stream (CDC)   ┌────────────────────────┐   │
│  │  Couchbase  │ ──────────────────► │   Kafka Connect        │   │
│  │  (orders    │                     │   Source Connector     │   │
│  │   bucket)   │ ◄────────────────── │   Sink Connector       │   │
│  └─────────────┘  Upsert / Delete    └────────────────────────┘   │
│         ▲                                       │ ▲                │
│  upsert/│remove                                 │ │                │
│  ┌──────┴──────┐              ┌─────────────────▼─┴────────────┐  │
│  │  Event Gen  │              │     Apache Kafka               │  │
│  │  (Python)   │              │  ┌──────────────────────────┐  │  │
│  └─────────────┘              │  │  couchbase.orders.cdc    │  │  │
│                               │  │  external.events         │  │  │
│                               │  │  external.events.dlq     │  │  │
│                               │  └──────────────────────────┘  │  │
│                               └───────────────────────────────── │  │
│                                               │                  │  │
│                               ┌───────────────▼──────────────┐  │  │
│                               │  Kafka UI (Redpanda Console) │  │  │
│                               └──────────────────────────────┘  │  │
└─────────────────────────────────────────────────────────────────────┘
```

### CDC Source Flow (Couchbase → Kafka)
Couchbase emits **DCP (Database Change Protocol)** events internally for every
mutation, deletion, or expiration. The Couchbase Kafka Source Connector subscribes
to this DCP stream and publishes events to `couchbase.orders.cdc` — with zero
impact on the application write path.

### Sink Flow (Kafka → Couchbase)
External systems (e.g., a logistics provider) publish events to `external.events`.
The Sink Connector consumes these and performs an **Upsert** into the `orders` bucket,
using `event_id` as the document key. A DLQ topic catches any malformed messages.

---

## Prerequisites

- Docker Engine 24+ and Docker Compose V2
- At least **6 GB RAM** available to Docker
- Ports free: `8080`, `8083`, `8091-8096`, `9092`

---

## Quick Start

```bash
# Clone / unzip the demo
cd couchbase-kafka-demo

# Build & start the full stack (~3-4 min first run)
docker compose up --build

# In a second terminal — watch the live logs
docker compose logs -f event-generator
```

### What happens automatically
1. Couchbase single-node cluster is initialized (512 MB KV quota)
2. `orders` bucket is created with DCP access enabled
3. Kafka Connect registers both Source and Sink connectors via REST
4. Event Generator starts:
   - **Source thread**: creates orders → mutates through lifecycle → deletes on delivery
   - **Sink thread**: publishes external shipment events to `external.events` topic

---

## UI Access

| Service            | URL                                              |
|--------------------|--------------------------------------------------|
| **Kafka UI**       | http://localhost:8080                            |
| **Couchbase Admin**| http://localhost:8091 (admin / password123)      |
| **Kafka Connect**  | http://localhost:8083/connectors                 |

---

## Demo Talking Points

### 1. DCP — Not Polling, Not Triggers
> "The connector uses Couchbase's native DCP protocol — the same internal
> replication stream used by XDCR. This means sub-millisecond CDC latency
> without any application-side changes, stored procedures, or polling queries."

### 2. Offset Management
> "Kafka Connect checkpoints the DCP sequence number (vBucket UUID + seqno)
> in Kafka's internal offset topic. If the connector restarts, it resumes exactly
> from where it left off — no duplicates, no data loss."

### 3. At-Least-Once Delivery
> "The source connector provides at-least-once guarantees. For exactly-once
> semantics downstream, consumers can use Kafka transactions or idempotent
> writes — both compatible with Couchbase's CAS (Compare-And-Swap) mechanism."

### 4. Bidirectional — Real-World Pattern
> "The sink connector demonstrates a common integration pattern: external
> systems emit domain events to Kafka, Couchbase consumes them as the
> operational store, and the same CDC stream feeds analytics or microservices."

### 5. Couchbase as the Single Source of Truth
> "Because DCP captures all mutations — whether from the app, the sink
> connector, or a bulk import — Kafka always reflects the true state of
> Couchbase. No dual-write inconsistency risk."

---

## Useful Commands

```bash
# List active connectors
curl -s http://localhost:8083/connectors | jq

# Check connector status
curl -s http://localhost:8083/connectors/couchbase-cdc-source/status | jq
curl -s http://localhost:8083/connectors/couchbase-sink/status | jq

# Pause / Resume source connector
curl -X PUT http://localhost:8083/connectors/couchbase-cdc-source/pause
curl -X PUT http://localhost:8083/connectors/couchbase-cdc-source/resume

# Query orders in Couchbase (N1QL)
curl -s -u Administrator:password123 \
  http://localhost:8093/query/service \
  -d 'statement=SELECT * FROM `orders` LIMIT 5' | jq .results

# Teardown
docker compose down -v
```

---

## Extending the Demo

| Extension                          | How                                                           |
|------------------------------------|---------------------------------------------------------------|
| Avro + Schema Registry             | Add `confluentinc/cp-schema-registry`, change converters      |
| Scoped collections (multi-tenant)  | Set `couchbase.collections=tenant_a.orders,tenant_b.orders`   |
| Filter by document type            | Implement `CouchbaseSourceFilter` with N1QL-style predicate   |
| XDCR + Kafka fan-out               | Add second Couchbase node, enable XDCR, observe dual-stream   |
| Capella (managed cloud)            | Replace `couchbase://couchbase` with `couchbases://cb.cloud`  |
| Flink / Spark downstream           | Point Flink SQL `kafka` connector at `couchbase.orders.cdc`   |

---

## File Structure

```
couchbase-kafka-demo/
├── docker-compose.yml          ← Full stack definition
├── kafka-connect/
│   └── Dockerfile              ← Confluent Connect + CB plugin
├── connectors/
│   ├── couchbase-source.json   ← CDC Source connector config
│   └── couchbase-sink.json     ← Sink connector config
├── scripts/
│   ├── bootstrap.sh            ← Cluster init + connector registration
│   └── event_generator.py     ← Order lifecycle + external event producer
└── README.md
```
