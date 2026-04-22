#!/bin/sh
# ─────────────────────────────────────────────────────────────
#  Bootstrap Script — Couchbase + Kafka CDC Demo
#  Initializes Couchbase cluster, creates bucket & user,
#  then registers Source + Sink connectors via REST API.
# ─────────────────────────────────────────────────────────────

set -e

CB_HOST="couchbase"
CB_PORT="8091"
CB_ADMIN="Administrator"
CB_PASS="password123"
CB_BUCKET="orders"
CONNECT_HOST="kafka-connect"
CONNECT_PORT="8083"

log() { echo "[bootstrap] $1"; }
wait_for() {
  local url="$1"
  local desc="$2"
  log "Waiting for $desc at $url ..."
  until curl -sf "$url" > /dev/null 2>&1; do
    sleep 3
  done
  log "$desc is ready."
}

# ── Wait for services ────────────────────────────────────────
wait_for "http://$CB_HOST:$CB_PORT/pools" "Couchbase"
wait_for "http://$CONNECT_HOST:$CONNECT_PORT/connectors" "Kafka Connect"

# ── Initialize Couchbase Single-Node Cluster ─────────────────
log "Initializing Couchbase cluster..."
curl -sf -X POST "http://$CB_HOST:$CB_PORT/pools/default" \
  -d "memoryQuota=512&indexMemoryQuota=256&ftsMemoryQuota=256" || true

curl -sf -X POST "http://$CB_HOST:$CB_PORT/node/controller/setupServices" \
  -d "services=kv%2Cindex%2Cn1ql%2Cfts" || true

curl -sf -X POST "http://$CB_HOST:$CB_PORT/settings/web" \
  -d "username=$CB_ADMIN&password=$CB_PASS&port=8091" || true

curl -sf -X POST "http://$CB_HOST:$CB_PORT/settings/indexes" \
  -u "$CB_ADMIN:$CB_PASS" \
  -d "storageMode=plasma" || true

log "Cluster initialized."

sleep 5

# ── Create 'orders' Bucket ───────────────────────────────────
log "Creating '$CB_BUCKET' bucket..."
curl -sf -X POST "http://$CB_HOST:$CB_PORT/pools/default/buckets" \
  -u "$CB_ADMIN:$CB_PASS" \
  -d "name=$CB_BUCKET&bucketType=couchbase&ramQuota=256&flushEnabled=1&replicaNumber=0" || \
  log "Bucket may already exist, continuing..."

sleep 5

# ── Create Kafka connector user with DCP access ──────────────
log "Creating Kafka connector RBAC user..."
curl -sf -X PUT "http://$CB_HOST:$CB_PORT/settings/rbac/users/local/kafka-connector" \
  -u "$CB_ADMIN:$CB_PASS" \
  -d "name=Kafka+Connector&password=kafka-connector-pass&roles=data_reader[orders],data_writer[orders],data_dcp_reader[orders]" || \
  log "RBAC user may already exist, continuing..."

# ── Create primary index on orders bucket ───────────────────
log "Creating primary index on orders bucket..."
sleep 10
curl -sf -X POST "http://$CB_HOST:8093/query/service" \
  -u "$CB_ADMIN:$CB_PASS" \
  -d 'statement=CREATE+PRIMARY+INDEX+IF+NOT+EXISTS+ON+`orders`' || \
  log "Index creation may have failed (service not ready), continuing..."

sleep 5

# ── Register Source Connector (CDC: Couchbase → Kafka) ───────
log "Registering Couchbase CDC Source connector..."
curl -sf -X POST "http://$CONNECT_HOST:$CONNECT_PORT/connectors" \
  -H "Content-Type: application/json" \
  -d @/connectors/couchbase-source.json

log "Source connector registered."

# ── Register Sink Connector (Kafka → Couchbase) ──────────────
log "Registering Couchbase Sink connector..."
curl -sf -X POST "http://$CONNECT_HOST:$CONNECT_PORT/connectors" \
  -H "Content-Type: application/json" \
  -d @/connectors/couchbase-sink.json

log "Sink connector registered."

# ── Verify connector status ──────────────────────────────────
sleep 5
log "Connector status:"
curl -s "http://$CONNECT_HOST:$CONNECT_PORT/connectors?expand=status" | \
  grep -o '"state":"[^"]*"' || true

log "─────────────────────────────────────────────────────────"
log "Bootstrap complete!"
log ""
log "  Couchbase Admin UI  → http://localhost:8091"
log "  Kafka UI            → http://localhost:8080"
log "  Kafka Connect REST  → http://localhost:8083/connectors"
log "─────────────────────────────────────────────────────────"
