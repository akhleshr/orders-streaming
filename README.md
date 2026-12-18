# Orders Streaming Platform

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8-231F20?logo=apachekafka&logoColor=white)
![Flink](https://img.shields.io/badge/Apache%20Flink-1.20%20(PyFlink)-E6526F?logo=apacheflink&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Cortex%20AI-29B5E8?logo=snowflake&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

An end-to-end data engineering project. One stream of order events feeds **two paths** that never block each other,
with **AI** where it helps the data platform and **checks** that prove the data is right.

| Path | Latency | Flow | Used for |
|---|---|---|---|
| **Real-time** | seconds | Kafka → Flink (Python) → Postgres → Streamlit | Live dashboard, drop alerts, large-order flags |
| **Warehouse** | minutes | Kafka → Kafka Connect → Snowflake bronze → silver → gold | Exact history, semantic layer, AI agent |

**Highlights:** checkpointed stream processing with idempotent upserts · medallion layers with dynamic tables ·
semantic view + Cortex Agent answering "why did revenue drop?" · 7 data quality checks every 5 minutes ·
read-only ops agent that explains failures · a reconcile that proves both paths agree.

---

## Contents
- [Architecture](#architecture)
- [What you need](#what-you-need)
- [Quick start (real-time path, 10 minutes)](#quick-start-real-time-path-10-minutes)
- [Full setup](#full-setup)
- [Verify it works](#verify-it-works)
- [Configuration](#configuration)
- [Turn it off](#turn-it-off)
- [Troubleshooting](#troubleshooting)
- [Project structure](#project-structure)
- [Design decisions](#design-decisions)
- [Roadmap](#roadmap)

---

## Architecture

```mermaid
flowchart LR
  P["Producer<br/><small>Python</small>"]
  K[("Kafka<br/><small>topic: orders</small>")]
  F["Flink job<br/><small>1-min counts + large-order rule</small>"]
  PG[("Postgres<br/><small>fast store</small>")]
  D["Streamlit<br/><small>live dashboard</small>"]
  C["Kafka Connect<br/><small>Snowflake connector</small>"]
  B[("Bronze<br/><small>raw events</small>")]
  S[("Silver<br/><small>clean, deduped</small>")]
  G[("Gold<br/><small>facts + dims</small>")]
  SV["Semantic view<br/><small>metric meanings</small>"]
  A2["Insight agent<br/><small>Cortex Agent</small>"]
  DQ["Data quality<br/><small>7 checks / 5 min</small>"]
  A3["Ops agent<br/><small>read-only</small>"]

  P -->|"key = order_id"| K
  K -->|"group: rt-dashboard"| F --> PG --> D
  K -->|"group: connect-…"| C --> B --> S --> G --> SV --> A2
  A2 -->|"Ask why"| D
  S --> DQ --> A3
  G -. "reconcile" .- PG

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
  class S silver
  class G gold
  class SV semantic
  class A2,A3 ai
  class DQ ops
```

| Color | Layer |
|---|---|
| ⬜ Gray | Source (producer) |
| 🟧 Orange | Streaming transport (Kafka, Kafka Connect) |
| 🟦 Blue | Real-time path (Flink, Postgres, dashboard) |
| 🟫 Bronze · ⬜ Silver · 🟨 Gold | Warehouse medallion layers (Snowflake) |
| 🩵 Cyan | Semantic layer |
| 🟪 Purple | AI (insight agent, ops agent) |
| 🟩 Green | Data quality |

Deeper design (correctness, time, objects, security, cost): **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**

---

## What you need

| Tool | Version | Check | Notes |
|---|---|---|---|
| Docker Desktop | 4.x | `docker --version` | Give it at least 6 GB of memory (Settings › Resources) |
| Python | 3.10+ | `python3 --version` | For the producer, dashboard and scripts |
| make, openssl, curl, git | any | `make --version` | Preinstalled on macOS and most Linux |
| Snowflake account | trial is fine | — | Only for the warehouse path. Role `ACCOUNTADMIN` for setup |

The real-time path runs fully offline. The Snowflake path needs an account
([free trial](https://signup.snowflake.com/)). Use a personal or trial account, not a company one.

---

## Quick start (real-time path, 10 minutes)

```bash
git clone https://github.com/akhleshr/orders-streaming.git
cd orders-streaming
cp .env.example .env

make up            # start Kafka + Postgres
make topic         # create topic "orders" (3 partitions, 7 days)
make venv          # Python virtual env with the producer's library
make produce       # send 5 orders/second — leave this running
```

In a **second terminal** (same folder):

```bash
make flink-up                                          # build + start Flink (first build: 5–10 min)
docker cp flink/job.py flink-jobmanager:/tmp/job.py
docker exec flink-jobmanager ./bin/flink run -d -py /tmp/job.py

.venv/bin/pip install -r dashboard/requirements.txt
.venv/bin/streamlit run dashboard/app.py               # opens http://localhost:8501
```

**Expected:** within 2 minutes the dashboard shows orders and revenue per minute, revenue by region,
and large orders. Flink UI: http://localhost:8081 (job `orders-per-minute-and-flags` = RUNNING).

---

## Full setup

Do the quick start first, then continue here for the warehouse path, the AI agents and the checks.

### Step 1 — Snowflake connection for your own login

Add a connection to `~/.snowflake/connections.toml` (create the file if needed):

```toml
[myconn]
account = "myorg-myaccount"        # your account identifier, with '-'
user = "YOUR_USER"
authenticator = "externalbrowser"  # signs in through your browser
```

Then set the same values in `.env` and load it:

```bash
# .env
SNOWFLAKE_ACCOUNT=myorg-myaccount
SNOWFLAKE_CONNECTION=myconn
```
```bash
set -a && source .env && set +a
```

### Step 2 — Snowflake objects and the connector's key pair

```bash
bash scripts/make_keys.sh          # prints a public key — copy it
```

Open `snowflake/00_setup.sql` in a Snowsight worksheet, paste the key into **step 6**, and run the whole file.
It creates the warehouse (auto-suspend 60 s, 5-credit monitor), the database with BRONZE/SILVER/GOLD schemas,
and a key-pair-only service user for the connector. **Expected:** `DESC USER` shows a value in `RSA_PUBLIC_KEY_FP`.

### Step 3 — Stream into Snowflake

```bash
docker compose -f local/docker-compose.yml --profile snowflake up -d --build kafka-connect
sleep 60                                             # Kafka Connect takes about a minute to start
bash scripts/register_snowflake_connector.sh         # status should end with "RUNNING"
```

**Expected** (Snowsight, after a minute):
```sql
SELECT COUNT(*) FROM ORDERS_STREAMING.BRONZE.RAW_ORDER_EVENTS;   -- growing
```

### Step 4 — Silver, gold, semantic view, agent and checks

Run these files in Snowsight **in order**. Each ends with check queries.

| File | Creates | Expected |
|---|---|---|
| `01_silver.sql` | Deduped events, one row per order | ~3% fewer events than bronze; ~5% orders cancelled |
| `02_gold.sql` | Minute and daily facts, product and region dims | Rows per minute and region |
| `03_semantic_view.sql` | `ORDERS_SV` (daily metrics) | Plain `SEMANTIC_VIEW(...)` query returns rows |
| `04_agent.sql` | 5-minute fact, extended `ORDERS_SV`, freshness function, `ORDERS_INSIGHT_AGENT` | Test call at the end returns an answer |
| `05_data_quality.sql` | `OPS` schema, 7 checks, task every 5 min | `7 checks run, 0 failed` |

If `04_agent.sql` reports a model or region error, run once as `ACCOUNTADMIN`:
```sql
ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION = 'ANY_REGION';
```

### Step 5 — Scripts and agents

```bash
set -a && source .env && set +a
.venv/bin/pip install -r agents/ops/requirements.txt
.venv/bin/python scripts/reconcile.py            # compare Postgres and Snowflake
.venv/bin/python agents/ops/ops_agent.py         # ops report (add --no-ai for rules only)
```

Restart the dashboard and use **Ask why** (first use opens a browser to sign in to Snowflake).

---

## Verify it works

| Test | How | Pass when |
|---|---|---|
| **Crash recovery** | `docker stop flink-taskmanager`, wait 2 min, `docker start flink-taskmanager` | No missing minute, no doubled minute; this returns 0 rows: `SELECT window_start, region, COUNT(*) FROM orders_per_minute GROUP BY 1,2 HAVING COUNT(*)>1;` |
| **Both paths agree** | `.venv/bin/python scripts/reconcile.py` | 0 order/cancel mismatches; Postgres revenue ~3% higher (explained below) |
| **Drop alert** | Restart the producer with `--drop-region West` | Dashboard warns within 1–2 minutes |
| **Insight agent** | After ~10 min of the drop, ask "Why did revenue drop in West?" | Answer names West, before/after numbers and data freshness |
| **Data quality** | `CALL ORDERS_STREAMING.OPS.RUN_DQ_CHECKS();` | `7 checks run, 0 failed` |
| **Ops agent** | Suspend a dynamic table, run the agent | Report names the suspended table and the fix |

**Last recorded results:** reconcile 55 rows, 0 mismatches, revenue +2.6% · ops agent correctly found all five
dynamic tables suspended from its rules alone.

> **Why is live revenue ~3% higher?** The producer sends ~3% duplicate events on purpose. Flink's counts ignore
> them (`COUNT(DISTINCT event_id)`), but its revenue is a plain sum. Silver removes duplicates, so the warehouse is
> exact. The live view is fast and close; the warehouse is the source of truth.

---

## Configuration

Set in `.env` (see `.env.example`), then `set -a && source .env && set +a`.

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | producer, dashboard, ops agent |
| `TOPIC` | `orders` | producer |
| `RATE` | `5` | producer (events per second) |
| `FAST_STORE_URL` | `postgresql://orders:orders@localhost:5432/fast_store` | dashboard, reconcile, ops agent |
| `SNOWFLAKE_ACCOUNT` | — | connector registration |
| `SNOWFLAKE_CONNECTION` | — | reconcile, dashboard Ask why, ops agent |
| `OPS_MODELS` | `claude-sonnet-4-5,…` | ops agent (first available model is used) |

Producer options: `--rate 10`, `-n 1000`, `--dry-run`, `--drop-region West`, `--drop-pct 0.5`.

---

## Turn it off

```bash
docker compose -f local/docker-compose.yml --profile flink --profile snowflake --profile dashboard stop
```
```sql
ALTER TASK ORDERS_STREAMING.OPS.DQ_TASK SUSPEND;
ALTER DYNAMIC TABLE ORDERS_STREAMING.SILVER.ORDER_EVENTS SUSPEND;
ALTER DYNAMIC TABLE ORDERS_STREAMING.SILVER.ORDERS SUSPEND;
ALTER DYNAMIC TABLE ORDERS_STREAMING.GOLD.FCT_ORDERS_MINUTE SUSPEND;
ALTER DYNAMIC TABLE ORDERS_STREAMING.GOLD.FCT_ORDERS_DAILY SUSPEND;
ALTER DYNAMIC TABLE ORDERS_STREAMING.GOLD.FCT_ORDERS_5MIN SUSPEND;
```
Use `RESUME` to start again. To delete all local data: `make reset`.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `pip install apache-flink` fails: `Include folder should be at '/opt/java/openjdk/include'` | `pemja` has no ARM wheel; the Flink image has only a JRE | Already handled in `flink/Dockerfile` (adds build tools + JDK). Rebuild: `make flink-up` |
| `Could not start the JobMaster` | Checkpoint folder owned by root | Handled in the Dockerfile; on an old volume: `docker exec -u root flink-jobmanager chown -R flink:flink /tmp/flink-checkpoints` |
| `NoSuchFileException: /tmp/pyflink/.../job.py` | Docker Desktop didn't pick up a changed `job.py` | Use `docker cp` + `-py /tmp/job.py` (as in the quick start) |
| `relation "flagged_orders" does not exist` | Database created before that table existed | `docker exec -i postgres psql -U orders -d fast_store < postgres/02_flagged_orders.sql` |
| `curl: (56) Recv failure` when registering the connector | Kafka Connect still starting | Wait a minute and rerun the script |
| `Connection '...' not found` | Connection name differs from `SNOWFLAKE_CONNECTION` | Match the `[name]` in `~/.snowflake/connections.toml` |
| `SNOWFLAKE.CORTEX.COMPLETE is not available` | New accounts can't use legacy Cortex functions | The project uses `AI_COMPLETE`; pull the latest code |
| DQ `freshness_minutes` FAIL, silver far behind bronze | Dynamic tables suspended | `ALTER DYNAMIC TABLE ... RESUME` (the ops agent reports this) |
| psql: `syntax error at or near "..."` | Leftover text in psql's buffer | Type `\r` then rerun |

---

## Project structure

```
├── producer/          Order generator (cancels + duplicates on purpose, --drop-region)
├── local/             docker-compose.yml — Kafka, Postgres; Flink, Connect, dashboard under profiles
├── postgres/          Fast-store tables
├── flink/             Python Flink job + image (PyFlink, Kafka and JDBC connectors)
├── dashboard/         Streamlit app + client for the insight agent
├── kafka-connect/     Kafka Connect image with the Snowflake connector
├── snowflake/         00_setup → 05_data_quality, run in order
├── scripts/           Key pair, connector registration, reconcile
├── agents/ops/        Ops agent (read-only)
├── agents/enrich/     Decision record: why there is no model in the stream
├── docs/              ARCHITECTURE.md
└── Makefile           Shortcuts: up, topic, venv, produce, peek, psql, flink-up, down, reset
```

---

## Design decisions

1. **One topic, two consumer groups.** The live view and the warehouse read independently; one can stop without affecting the other.
2. **At-least-once + upserts.** Flink checkpoints offsets and state together; sinks upsert on a key, so replays overwrite instead of double counting.
3. **Fast and close vs exact.** The live path favors speed; silver dedupes and is the source of truth. The reconcile measures the gap.
4. **No model in the stream.** The large-order flag is a rule. A model added cost and delay for no gain ([decision record](agents/enrich/README.md)).
5. **AI on governed data.** The insight agent reads the semantic view, numbers come only from SQL, and every answer states data freshness.
6. **Read-only ops agent.** It gathers facts, applies rules, and explains with AI — it suggests fixes, people run them.
7. **Least privilege.** The connector's service user is key-pair only and can write only to BRONZE.

---

## Roadmap

- [x] Real-time path, crash test, dashboard, drop alert
- [x] Snowflake medallion layers, semantic view, reconcile
- [x] Insight agent (Ask why), data quality checks, ops agent
- [ ] AWS deployment with Terraform: MSK, Managed Service for Apache Flink, RDS for PostgreSQL, MSK Connect
- [ ] GitHub Actions: tests on pull requests → dev → smoke test → prod (approval) → manual destroy
