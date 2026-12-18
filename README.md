# orders-streaming

Learning project: order events → Kafka → two paths.
- **Real-time:** Flink (Python) → Postgres → live Streamlit dashboard
- **History, ETL and AI:** Snowflake connector → bronze → silver → gold → semantic view → insight agent

AI in three places: tagging orders in the stream (A1), an insight agent on gold (A2),
and a read-only ops agent that explains failures (A3).
Run everything locally first, then GitHub Actions + Terraform to AWS for a few hours, then destroy.

## Layout
```
producer/   fake order events (Python)          ← ready
local/      docker-compose.yml                   ← ready (Kafka + Postgres; Flink under a profile)
postgres/   fast-store table (orders_per_minute) ← ready
flink/      Python Flink job + Dockerfile        ← Dockerfile ready, job next
snowflake/  bronze, silver, gold, semantic view, agent
agents/     enrich (A1), ops (A3)
dashboard/  Streamlit live dashboard
infra/      Terraform for AWS
.github/    CI/CD workflows
```

## Step 1: Kafka + producer (do this first)
Needs Docker Desktop and Python 3.10+.
```bash
make up          # start Kafka + Postgres
make topic       # create the orders topic (3 partitions, 7 days)
make venv        # Python env with confluent-kafka
make produce     # send 5 orders/second, Ctrl+C to stop
make peek        # in another terminal: see the first 5 events
make psql        # check the orders_per_minute table exists:  \d orders_per_minute
```
No Kafka yet? `python3 producer/producer.py --dry-run -n 10` prints events without sending.

### What an event looks like
```json
{"event_id": "…", "order_id": "…", "user_id": "u0261", "product": "Phone", "quantity": 1,
 "amount": 800.0, "region": "Central", "status": "placed", "event_time": "2026-12-17T22:07:32.843+00:00"}
```
- Message key = `order_id`, so all events for one order land in the same partition, in order.
- About 5% of events cancel an earlier order (same `order_id`, `status: "cancelled"`).
- About 3% are exact duplicates (same `event_id`). Silver will drop these.

## Step 2 (next): Flink job
`make flink-up` builds the Flink image with Python. Flink UI: http://localhost:8081.

## Not tested yet
The producer was checked in dry-run mode only. The compose file, the Flink Dockerfile
(image tag `flink:1.20`, `apache-flink==1.20.0`, Kafka connector `3.3.0-1.20`) and the Makefile
have not been run. Check versions if a build fails.
