"""
event_generator.py — Couchbase + Kafka CDC Demo
─────────────────────────────────────────────────
Simulates an order management system:
  1. Creates/updates/deletes Orders in Couchbase  → triggers DCP → Kafka CDC topic
  2. Publishes external shipment events to Kafka  → sinked back to Couchbase

Shows both Source CDC and Sink flows in action.
"""

import os
import sys
import time
import json
import random
import uuid
from datetime import datetime, timezone, timedelta
from threading import Thread

# ── Dependencies ─────────────────────────────────────────────
try:
    from couchbase.cluster import Cluster
    from couchbase.options import ClusterOptions, UpsertOptions
    from couchbase.auth import PasswordAuthenticator
    from couchbase.exceptions import DocumentNotFoundException
    import couchbase.subdocument as SD
except ImportError:
    print("[generator] Installing couchbase SDK...")
    os.system("pip install couchbase --quiet")
    from couchbase.cluster import Cluster
    from couchbase.options import ClusterOptions, UpsertOptions
    from couchbase.auth import PasswordAuthenticator
    from couchbase.exceptions import DocumentNotFoundException
    import couchbase.subdocument as SD

try:
    from confluent_kafka import Producer
except ImportError:
    os.system("pip install confluent-kafka --quiet")
    from confluent_kafka import Producer

try:
    from faker import Faker
except ImportError:
    os.system("pip install faker --quiet")
    from faker import Faker

# ── Config ────────────────────────────────────────────────────
CB_HOST    = os.getenv("CB_HOST",    "couchbase")
CB_USER    = os.getenv("CB_USER",    "Administrator")
CB_PASS    = os.getenv("CB_PASS",    "password123")
CB_BUCKET  = os.getenv("CB_BUCKET",  "orders")
KAFKA_BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

ORDER_LIFECYCLE_INTERVAL = 4    # seconds between order mutations
EXTERNAL_EVENT_INTERVAL  = 7    # seconds between external Kafka events
LIFECYCLE_BATCH_SIZE     = 3    # number of concurrent active orders

fake = Faker()

# ── Status machine ────────────────────────────────────────────
ORDER_STATES   = ["PENDING", "CONFIRMED", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]
CANCEL_CHANCE  = 0.10  # 10% of orders get cancelled

PRODUCTS = [
    {"sku": "CB-SERVER-ENT",  "name": "Couchbase Enterprise License",    "price": 4999.00},
    {"sku": "CB-CAPELLA-PRO", "name": "Capella Provisioned (Pro Tier)",  "price": 299.00},
    {"sku": "CB-MOBILE-LIC",  "name": "Couchbase Mobile Runtime",        "price": 149.00},
    {"sku": "CB-SYNC-GW",     "name": "Sync Gateway Cluster Node",       "price": 799.00},
    {"sku": "CB-ANALYTICS",   "name": "Analytics Service Add-on",        "price": 599.00},
]

# ── Couchbase Connection ──────────────────────────────────────
def connect_couchbase():
    print(f"[generator] Connecting to Couchbase @ {CB_HOST}...")
    for attempt in range(30):
        try:
            auth    = PasswordAuthenticator(CB_USER, CB_PASS)
            cluster = Cluster(f"couchbase://{CB_HOST}", ClusterOptions(auth))
            cluster.wait_until_ready(timedelta(seconds=15))
            bucket  = cluster.bucket(CB_BUCKET)
            coll    = bucket.default_collection()
            print("[generator] Couchbase connected.")
            return cluster, coll
        except Exception as e:
            print(f"[generator] Waiting for Couchbase ({attempt+1}/30): {e}")
            time.sleep(5)
    raise RuntimeError("Could not connect to Couchbase after 30 attempts")

# ── Kafka Producer ────────────────────────────────────────────
def make_producer():
    print(f"[generator] Connecting Kafka producer @ {KAFKA_BOOT}...")
    producer = Producer({"bootstrap.servers": KAFKA_BOOT})
    print("[generator] Kafka producer ready.")
    return producer

def publish(producer, topic, key, payload):
    producer.produce(
        topic=topic,
        key=str(key),
        value=json.dumps(payload),
    )
    producer.poll(0)

# ── Order factory ─────────────────────────────────────────────
def make_order():
    product  = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    return {
        "type":       "order",
        "order_id":   order_id,
        "customer": {
            "name":    fake.name(),
            "email":   fake.company_email(),
            "company": fake.company(),
            "country": random.choice(["DE", "AT", "CH", "US", "GB"]),
        },
        "product":    product,
        "quantity":   quantity,
        "total_usd":  round(product["price"] * quantity, 2),
        "status":     "PENDING",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

# ── Source thread: mutate orders in Couchbase ─────────────────
def order_lifecycle_thread(coll):
    """
    Continuously creates and advances orders through their lifecycle.
    Each mutation triggers a DCP event → Kafka via Source Connector.
    """
    active_orders = {}
    print("[source] Order lifecycle thread started.")

    while True:
        try:
            # Create a new order if under batch size
            if len(active_orders) < LIFECYCLE_BATCH_SIZE:
                order = make_order()
                oid   = order["order_id"]
                coll.upsert(oid, order)
                active_orders[oid] = order
                print(f"[source] ✚ Created  {oid} | {order['product']['name']} | {order['customer']['country']}")

            # Advance existing orders
            finished = []
            for oid, order in list(active_orders.items()):
                current_idx = ORDER_STATES.index(order["status"])

                if order["status"] in ("DELIVERED", "CANCELLED"):
                    finished.append(oid)
                    # Delete delivered orders after a beat (show TTL/expiry CDC event)
                    if order["status"] == "DELIVERED":
                        time.sleep(1)
                        coll.remove(oid)
                        print(f"[source] ✕ Deleted  {oid} (delivered, cleaned up)")
                    continue

                # Advance state or cancel
                if random.random() < CANCEL_CHANCE and current_idx < 3:
                    next_status = "CANCELLED"
                else:
                    next_status = ORDER_STATES[current_idx + 1]

                order["status"]     = next_status
                order["updated_at"] = datetime.now(timezone.utc).isoformat()

                coll.replace(oid, order)
                print(f"[source] ⟳ Updated  {oid} → {next_status}")

            for oid in finished:
                del active_orders[oid]

        except Exception as e:
            print(f"[source] ERROR: {e}")

        time.sleep(ORDER_LIFECYCLE_INTERVAL)


# ── Sink thread: publish external events to Kafka ────────────
def external_events_thread(producer):
    """
    Simulates an external system (e.g., logistics provider) pushing
    shipment events to Kafka → sinked into Couchbase by Sink Connector.
    """
    carriers = ["DHL", "FedEx", "UPS", "DPD", "Hermes"]
    print("[sink]   External events thread started.")

    while True:
        try:
            event_id  = f"SHIP-{uuid.uuid4().hex[:8].upper()}"
            event = {
                "event_id":    event_id,
                "type":        "shipment_update",
                "carrier":     random.choice(carriers),
                "tracking_no": fake.bothify(text="??###########"),
                "status":      random.choice(["IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"]),
                "location":    fake.city(),
                "timestamp":   datetime.now(timezone.utc).isoformat(),
                "eta_hours":   random.randint(1, 72),
            }
            publish(producer, "external.events", event_id, event)
            producer.flush()
            print(f"[sink]   ⟶ Published external.events | {event_id} | {event['carrier']} | {event['status']}")

        except Exception as e:
            print(f"[sink]   ERROR: {e}")

        time.sleep(EXTERNAL_EVENT_INTERVAL)


# ── Main ──────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print("  Couchbase + Kafka CDC Demo — Event Generator")
    print("=" * 60)

    _, coll   = connect_couchbase()
    producer  = make_producer()

    t1 = Thread(target=order_lifecycle_thread, args=(coll,),     daemon=True)
    t2 = Thread(target=external_events_thread, args=(producer,), daemon=True)

    t1.start()
    t2.start()

    print("[generator] Both threads running. Press Ctrl+C to stop.\n")

    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        print("\n[generator] Shutting down.")
        producer.flush()
        sys.exit(0)
