"""
Order event producer for orders-streaming.

Sends fake order events to the Kafka topic `orders`.
On purpose it also sends:
  - cancellations  (a second event for an earlier order, status = "cancelled")
  - duplicates     (the exact same event sent twice, same event_id)
so you can watch the pipeline handle them later.

Run:
    python producer/producer.py                 # send to Kafka (localhost:9092)
    python producer/producer.py --dry-run -n 10 # just print 10 events, no Kafka needed
    python producer/producer.py --drop-region West   # West loses 70% of its orders
"""
import argparse
import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

# product -> unit price
PRODUCTS = {
    "Laptop": 1200.00,
    "Phone": 800.00,
    "Headphones": 150.00,
    "Watch": 350.00,
    "Charger": 25.00,
}
REGIONS = ["East", "West", "Central", "South"]

CANCEL_RATE = 0.05     # 5% of events are a cancel of an earlier order
DUPLICATE_RATE = 0.03  # 3% of events are sent twice


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def new_order() -> dict:
    product = random.choice(list(PRODUCTS))
    qty = random.choices([1, 2, 3], weights=[80, 15, 5])[0]
    return {
        "event_id": str(uuid.uuid4()),    # unique per event (used to drop duplicates)
        "order_id": str(uuid.uuid4()),    # unique per order (Kafka message key)
        "user_id": f"u{random.randint(1, 500):04d}",
        "product": product,
        "quantity": qty,
        "amount": round(PRODUCTS[product] * qty, 2),
        "region": random.choice(REGIONS),
        "status": "placed",
        "event_time": now_utc(),
    }


def cancel_of(order: dict) -> dict:
    """A new event for an existing order, with status cancelled."""
    ev = dict(order)
    ev["event_id"] = str(uuid.uuid4())
    ev["status"] = "cancelled"
    ev["event_time"] = now_utc()
    return ev


def events(recent: list, drop_region: str = "", drop_pct: float = 0.0):
    """Yield events forever. `recent` keeps the last orders so we can cancel one.
    With drop_region set, that region's new orders are skipped drop_pct of the time
    (simulates a sudden drop, to test the dashboard alert)."""
    while True:
        r = random.random()
        if r < CANCEL_RATE and recent:
            ev = cancel_of(recent.pop(random.randrange(len(recent))))
        else:
            ev = new_order()
            if drop_region and ev["region"] == drop_region and random.random() < drop_pct:
                yield None                  # this order never happens (its time slot stays empty)
                continue
            recent.append(ev)
            del recent[:-200]               # keep the list small
        yield ev
        if random.random() < DUPLICATE_RATE:
            yield ev                        # exact duplicate: same event_id


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=float, default=float(os.getenv("RATE", "5")), help="events per second")
    p.add_argument("-n", type=int, default=0, help="stop after n events (0 = run forever)")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending")
    p.add_argument("--drop-region", default="", choices=[""] + REGIONS,
                   help="simulate a drop: skip most new orders from this region")
    p.add_argument("--drop-pct", type=float, default=0.7, help="share of that region's orders to skip (0-1)")
    args = p.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.getenv("TOPIC", "orders")

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer    # imported here so --dry-run needs no Kafka library
        producer = Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",                 # wait until Kafka has stored it
            "enable.idempotence": True,    # no duplicates from producer retries
            "linger.ms": 50,               # small batches
        })

    stop = False

    def handle_stop(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    sent = 0
    recent = []
    delay = 1.0 / args.rate if args.rate > 0 else 0
    if args.drop_region:
        print(f"simulating a drop: skipping {args.drop_pct:.0%} of {args.drop_region} orders", file=sys.stderr)
    for ev in events(recent, args.drop_region, args.drop_pct):
        if stop or (args.n and sent >= args.n):
            break
        if ev is None:                     # skipped by --drop-region: wait, send nothing
            if delay and not args.dry_run:
                time.sleep(delay)
            continue
        if args.dry_run:
            print(json.dumps(ev))
        else:
            producer.produce(topic, key=ev["order_id"], value=json.dumps(ev))
            producer.poll(0)               # handle delivery reports
        sent += 1
        if sent % 100 == 0 and not args.dry_run:
            print(f"sent {sent} events", file=sys.stderr)
        if delay and not args.dry_run:
            time.sleep(delay)

    if producer:
        producer.flush(10)
    print(f"done: {sent} events", file=sys.stderr)


if __name__ == "__main__":
    main()
