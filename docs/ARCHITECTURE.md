# Architecture

## 1. Goal

Show one stream of order events serving two needs, without either one slowing the other:

- a **live view** that is seconds old and good enough to act on, and
- a **warehouse** that is minutes old, exact, and the place for history, ETL and AI.

Then add AI where it helps the data platform: answering business questions from governed metrics, and explaining pipeline problems to the data team.

## 2. Big picture

```mermaid
flowchart LR
  subgraph Source
    P["Producer<br/>Python"]
  end
  subgraph Streaming
    K[("Kafka<br/>topic: orders<br/>3 partitions, 7 days")]
  end
  subgraph RealTime["Real-time path (seconds)"]
    F["Flink job, Python<br/>1-min windows + large-order rule<br/>checkpoint every 30 s"]
    PG[("Postgres<br/>orders_per_minute<br/>flagged_orders")]
    D["Streamlit dashboard"]
  end
  subgraph Warehouse["Snowflake path (minutes)"]
    C["Kafka Connect<br/>Snowflake connector v4"]
    B[("BRONZE<br/>RAW_ORDER_EVENTS")]
    S1["SILVER.ORDER_EVENTS<br/>deduped events"]
    S2["SILVER.ORDERS<br/>one row per order"]
    G1["GOLD.FCT_ORDERS_MINUTE"]
    G2["GOLD.FCT_ORDERS_DAILY"]
    G3["GOLD.FCT_ORDERS_5MIN"]
    SV["GOLD.ORDERS_SV<br/>semantic view"]
    DQ["OPS: DQ checks<br/>task every 5 min"]
  end
  subgraph AI["AI"]
    A2["A2: insight agent<br/>Cortex Agent"]
    A3["A3: ops agent<br/>read-only"]
  end

  P -->|"key = order_id"| K
  K -->|"group: rt-dashboard"| F
  F -->|"upsert on (window_start, region)"| PG
  PG --> D
  K -->|"group: connect-ORDERS_SNOWFLAKE_SINK"| C
  C -->|"Snowpipe Streaming"| B
  B --> S1 --> S2
  S1 --> G1
  S1 --> G3
  S2 --> G2 --> SV
  G3 --> SV
  SV --> A2
  A2 -->|"Ask why"| D
  S1 --> DQ --> A3
  K -.->|"lag"| A3
  F -.->|"job state"| A3
  C -.->|"status"| A3

  classDef source fill:#F3F4F6,stroke:#6B7280,color:#111827
  classDef stream fill:#FFEDD5,stroke:#EA580C,color:#7C2D12
  classDef realtime fill:#DBEAFE,stroke:#2563EB,color:#1E3A8A
  classDef bronze fill:#F5E1CE,stroke:#A16207,color:#5B3A12
  classDef silver fill:#E5E7EB,stroke:#4B5563,color:#1F2937
  classDef gold fill:#FEF3C7,stroke:#CA8A04,color:#713F12
  classDef semantic fill:#CFFAFE,stroke:#0891B2,color:#164E63
  classDef ai fill:#EDE9FE,stroke:#7C3AED,color:#4C1D95
  classDef ops fill:#DCFCE7,stroke:#16A34A,color:#14532D

  class P source
  class K,C stream
  class F,PG,D realtime
  class B bronze
  class S1,S2 silver
  class G1,G2,G3 gold
  class SV semantic
  class A2,A3 ai
  class DQ ops

  style Source fill:#FFFFFF,stroke:#D1D5DB
  style Streaming fill:#FFFFFF,stroke:#D1D5DB
  style RealTime fill:#F8FAFF,stroke:#93C5FD
  style Warehouse fill:#FFFDF7,stroke:#FCD34D
  style AI fill:#FAF7FF,stroke:#C4B5FD
```

**Colors:** gray = source · orange = streaming transport · blue = real-time path ·
bronze / silver / gold = medallion layers · cyan = semantic layer · purple = AI · green = data quality.
Solid arrows carry data; dashed arrows are read-only signals the ops agent checks.

**Key idea:** Kafka keeps every event, and each reader (consumer group) keeps its own bookmark (offset).
Flink and the Snowflake connector read the same topic independently, at their own pace.
If one stops, the other carries on, and the stopped one catches up from its bookmark.

## 3. Components

| # | Component | What it does | Key setting | Local | AWS (planned) |
|---|---|---|---|---|---|
| 1 | Producer | Sends fake orders; ~5% cancels, ~3% exact duplicates; `--drop-region` | Message key = `order_id` | Python on the Mac | ECS / small EC2 |
| 2 | Kafka | Ordered log of events, kept 7 days | 3 partitions, auto-create off | `apache/kafka` (KRaft) in Docker | Amazon MSK |
| 3 | Flink job | 1-minute windows by region (orders, revenue, cancels) + flags orders of 2,000+ | Checkpoint 30 s; watermark 5 s; one statement set | PyFlink in Docker | Managed Service for Apache Flink (ZIP in S3) |
| 4 | Fast store | Per-minute numbers and flagged large orders for the dashboard | Keys `(window_start, region)` and `order_id` | Postgres 16 in Docker | RDS for PostgreSQL |
| 5 | Dashboard | Charts, cards, drop alert, consumer lag, large orders, "Ask why" | Refresh every 5 s | Streamlit on the Mac | Same image on ECS / App Runner |
| 6 | Kafka Connect | Lands every raw event in Snowflake | Snowpipe Streaming, key-pair user | `cp-kafka-connect` in Docker | MSK Connect |
| 7 | Bronze | Raw events, never changed | `RECORD_CONTENT`, `RECORD_METADATA` (VARIANT) | Snowflake | Snowflake |
| 8 | Silver | Typed, deduped events; one row per order | Dynamic tables, 5-minute lag | Snowflake | Snowflake |
| 9 | Gold | Minute, 5-minute and daily facts; product and region dims | Dynamic tables + plain dims | Snowflake | Snowflake |
| 11 | Data quality | 7 checks, results history | Procedure + task every 5 min | Snowflake | Snowflake |
| 12 | Insight agent (A2) | Answers business questions from the semantic view | Analyst tool + freshness tool | Snowflake | Snowflake |
| 13 | Ops agent (A3) | Explains pipeline problems | Read-only; rules + `AI_COMPLETE` | Python on the Mac | Lambda on a CloudWatch alarm |
| 10 | Semantic view | Meaning of metrics, joins, synonyms | Names never equal column names | Snowflake | Snowflake |

## 4. The event

```json
{
  "event_id":   "uuid, unique per event (used to drop duplicates)",
  "order_id":   "uuid, unique per order (Kafka key)",
  "user_id":    "u0261",
  "product":    "Phone",
  "quantity":   1,
  "amount":     800.0,
  "region":     "Central",
  "status":     "placed | cancelled",
  "event_time": "2026-12-17T22:07:32.843+00:00"
}
```
- A cancel is a **new event** for an existing `order_id` with `status = "cancelled"`.
- A duplicate is the **same event** (same `event_id`) sent twice.

## 5. Correctness: no loss, no double counting

**Producer → Kafka.** `acks=all` and `enable.idempotence=true`: Kafka confirms every write and producer retries don't create copies.

**Flink.** Every 30 s Flink saves a checkpoint: the Kafka offsets it has read **and** its window counts, together.
After a crash it goes back to that checkpoint and reads the events after it again (at-least-once).
The sink writes with **upsert** on `(window_start, region)`, so a replayed minute overwrites its row instead of adding one.
Proven by the crash test (stop the task manager for 2 minutes, start it again).

**Snowflake.** The connector tracks its own offsets. Silver removes duplicates by `event_id` and folds cancels into the order,
so silver and gold are exact.

**Reconcile.** `scripts/reconcile.py` compares the last 30 minutes in Postgres and in `GOLD.FCT_ORDERS_MINUTE`.
Last run: 0 order/cancel mismatches, 0 missing rows, Postgres revenue +2.6%.
The gap is by design for now: Flink's orders and cancels use `COUNT(DISTINCT event_id)`, but revenue is a plain `SUM`,
so duplicates still add revenue. **The live view is fast and close; the warehouse is exact.**

## 6. Time

- `event_time` is UTC from the producer. Both paths cut it to milliseconds and treat it as UTC, so their minutes line up.
- Flink uses event time with a 5-second watermark: a minute is written about 5 s after it ends.
  An idle partition doesn't hold windows open (`table.exec.source.idle-timeout = 10 s`).
- Snowflake gold uses `DATE_TRUNC('minute', event_time_utc)` with the same meaning.

## 7. Snowflake objects

| Schema | Object | Type | Grain |
|---|---|---|---|
| BRONZE | `RAW_ORDER_EVENTS` | Table (created by the connector) | One row per Kafka message |
| SILVER | `ORDER_EVENTS` | Dynamic table, 5 min | One row per `event_id` |
| SILVER | `ORDERS` | Dynamic table, 5 min | One row per `order_id`, latest status |
| GOLD | `FCT_ORDERS_MINUTE` | Dynamic table, 5 min | Minute × region (for reconcile) |
| GOLD | `FCT_ORDERS_DAILY` | Dynamic table, 5 min | Day × region × product, gross and net revenue |
| GOLD | `FCT_ORDERS_5MIN` | Dynamic table, 5 min | 5-minute bucket × region × product (for "why" questions) |
| GOLD | `DIM_PRODUCT`, `DIM_REGION` | Tables | One row per product / region |
| GOLD | `GET_DATA_FRESHNESS()` | SQL function (returns OBJECT) | Latest event time, minutes behind now |
| GOLD | `ORDERS_INSIGHT_AGENT` | Cortex Agent | Tools: Analyst on `ORDERS_SV`, freshness function |
| OPS | `DQ_RESULTS`, `DQ_LATEST` | Table, view | One row per check per run |
| OPS | `RUN_DQ_CHECKS()`, `DQ_TASK` | Procedure, task | Runs the 7 checks every 5 minutes |
| GOLD | `ORDERS_SV` | Semantic view | Daily metrics (orders, cancellations, gross/net revenue, cancel rate) + recent 5-minute metrics |

**Semantic view rule:** fact, dimension and metric names never match a column name (e.g. metric `total_net_revenue`
reads column `net_revenue`). Otherwise Snowflake sees a loop. Plain words ("revenue", "sales", "region") are synonyms.
"Revenue" means **net** revenue (after cancels) by default.

## 8. Security

- **Connector user:** `KAFKA_CONNECTOR_USER`, `TYPE = SERVICE`, key pair only, no password.
  Its role can only use the BRONZE schema (create table, stage, pipe).
- **Keys:** `scripts/make_keys.sh` writes them to `keys/`, which is in `.gitignore`. The register script reads the key at run time.
- **People** sign in with their own Snowflake login (browser OAuth); the reconcile script uses it, not the service user.
- **Local passwords** (`orders`/`orders` for Postgres) only work inside Docker. On AWS they move to Secrets Manager.

## 9. Cost controls

- Warehouse `ORDERS_WH`: XS, auto-suspend 60 s, resource monitor `ORDERS_RM` stops it at 5 credits/month.
- Dynamic tables refresh every 5 minutes only while data changes; suspend them when you stop for the day.
- The connector uses Snowpipe Streaming, billed separately from the warehouse.
- AWS (later): run for a few hours with `terraform destroy` at the end and a budget alert set first.

## 10. Data quality

`OPS.RUN_DQ_CHECKS()` runs every 5 minutes (task `OPS.DQ_TASK`) over the last 60 minutes of data, ending at the latest event:

| Check | Rule | Catches |
|---|---|---|
| `freshness_minutes` | ≤ 10 | Data stopped arriving or silver stopped refreshing |
| `duplicate_rate` | ≤ 0.08 | Bronze-to-silver dedupe off (normal ≈ 3%) |
| `invalid_amount_count` | = 0 | Zero, negative or missing amounts |
| `unknown_region_count` | = 0 | Region not in `DIM_REGION` |
| `unknown_product_count` | = 0 | Product not in `DIM_PRODUCT` |
| `orphan_cancel_count` | = 0 | Cancel with no placed order |
| `dt_refresh_failures_1h` | = 0 | A dynamic table refresh failed or was cancelled |

## 11. AI

| | Where | What it does | Safety rule |
|---|---|---|---|
| **A2 insight agent** | Snowflake, on `ORDERS_SV` | Answers "why did revenue drop in West?" from the dashboard: checks freshness, compares the recent window with the one before, breaks it down by region, product and cancels | Numbers only from SQL; states how current the data is; shows the SQL it ran |
| **A3 ops agent** | Python script (later a Lambda) | Gathers DQ results, dynamic table states and errors, freshness, connector and Flink status, Kafka lag, Docker errors; rules point at the cause; `AI_COMPLETE` writes the explanation and fix steps | Read-only; suggests fixes, never runs them |

**Not AI:** the large-order flag in Flink is a plain rule (amount ≥ 2,000). A model was tried and removed:
for a numeric check it only adds cost, delay and a failure point. See `agents/enrich/README.md`.

## 12. Local vs AWS

| Local | AWS (planned) |
|---|---|
| Kafka in Docker | Amazon MSK |
| Flink in Docker | Managed Service for Apache Flink (Python job as a ZIP in S3) |
| Postgres in Docker | RDS for PostgreSQL (db.t4g.micro) |
| Kafka Connect in Docker | MSK Connect |
| Streamlit on the Mac | Same image on ECS / App Runner |
| `.env` file | Secrets Manager |

Only configuration changes between the two; the code stays the same. CI/CD (GitHub Actions + Terraform):
tests on each pull request → deploy to dev on merge → smoke test → prod with approval → a manual `destroy` workflow.
