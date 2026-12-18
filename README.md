# orders-streaming

A data engineering project: one stream of order events, two paths, and AI where it helps the platform.

- **Real-time path (seconds):** Kafka → **Flink (Python)** → Postgres → live **Streamlit** dashboard
- **Warehouse path (minutes):** Kafka → **Kafka Connect** → **Snowflake** bronze → silver → gold → semantic view
- **AI:** an **insight agent** that answers "why did revenue drop?" from governed metrics (A2), and a read-only **ops agent** that explains pipeline problems to the data team (A3)
- **Quality:** crash test, a reconcile between the two paths, and 7 data quality checks every 5 minutes

Runs on a Mac with Docker. AWS (via GitHub Actions + Terraform) comes later, for short runs only.

```mermaid
flowchart LR
  P["Producer<br/>Python"] -->|"topic: orders<br/>key = order_id"| K[("Kafka")]
  K -->|"group: rt-dashboard"| F["Flink, Python<br/>1-min counts + large-order rule"]
  F -->|"upsert"| PG[("Postgres<br/>orders_per_minute<br/>flagged_orders")]
  PG --> D["Streamlit dashboard"]
  K -->|"group: connect-ORDERS_SNOWFLAKE_SINK"| C["Kafka Connect<br/>Snowflake connector v4"]
  C -->|"Snowpipe Streaming"| B[("BRONZE")]
  B --> S["SILVER"] --> G["GOLD"] --> SV["Semantic view<br/>ORDERS_SV"]
  SV --> A2["A2 insight agent"]
  A2 -->|"Ask why"| D
  S --> DQ["OPS: 7 DQ checks<br/>every 5 min"]
  DQ --> A3["A3 ops agent<br/>read-only"]
  G -. "reconcile" .- PG
```

Full design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## Status

| Part | State | Proof |
|---|---|---|
| Producer (cancels + duplicates on purpose, `--drop-region`) | Done | Events visible with `make peek` |
| Kafka (local, KRaft) | Done | Topic `orders`, 3 partitions, 7 days |
| Flink job (Python): per-minute counts + large-order rule | Done | Rows in `orders_per_minute`, `flagged_orders` |
| Crash test (checkpoint + upsert) | Passed | No missing minutes, no double counts |
| Streamlit dashboard + drop alert + large orders | Done | Alert fires with `--drop-region West` |
| Kafka Connect → Snowflake bronze | Done | Rows in `BRONZE.RAW_ORDER_EVENTS` |
| Silver, gold, semantic view | Done | Check queries in each SQL file |
| Reconcile Postgres vs Snowflake | Passed | 0 order/cancel mismatches; revenue +2.6% in Postgres (expected) |
| A2 insight agent ("Ask why") | Done | Answers from the dashboard with the SQL it ran |
| Data quality checks (task every 5 min) | Done | `OPS.DQ_LATEST` |
| A3 ops agent | Done | Found suspended dynamic tables from rules alone |
| AWS + GitHub Actions CI/CD | Next | |

## Repo layout

```
producer/        Python order generator
local/           docker-compose.yml (Kafka, Postgres; Flink, Connect, dashboard under profiles)
postgres/        init.sql, 02_flagged_orders.sql
flink/           Python Flink job + Dockerfile (PyFlink, Kafka + JDBC connectors)
dashboard/       Streamlit app, agent_client.py (calls A2), Dockerfile
kafka-connect/   Kafka Connect image with the Snowflake connector
snowflake/       00_setup, 01_silver, 02_gold, 03_semantic_view, 04_agent, 05_data_quality
scripts/         make_keys.sh, register_snowflake_connector.sh, reconcile.py
agents/ops/      A3 ops agent
agents/enrich/   decision record: why there is no model in the stream
infra/           Terraform for AWS (next)
docs/            ARCHITECTURE.md
```

## Run it locally

**Needs:** Docker Desktop, Python 3.10+, `openssl`, a personal or trial Snowflake account.

### 1. Kafka, Postgres and the producer
```bash
make up          # Kafka + Postgres
make topic       # create topic "orders" (3 partitions, 7 days)
make venv        # Python env
make produce     # 5 orders/second; Ctrl+C to stop
make peek        # (other terminal) see 5 events
```

### 2. Flink job (Python)
```bash
make flink-up                                                   # first build takes a few minutes
docker exec -i postgres psql -U orders -d fast_store < postgres/02_flagged_orders.sql   # existing DBs only
docker cp flink/job.py flink-jobmanager:/tmp/job.py
docker exec flink-jobmanager ./bin/flink run -d -py /tmp/job.py
```
Flink UI: http://localhost:8081 — job `orders-per-minute-and-flags` should be RUNNING.
(`docker cp` avoids a Docker Desktop issue where a replaced file in the shared folder isn't seen.)

### 3. Dashboard
```bash
.venv/bin/pip install -r dashboard/requirements.txt
.venv/bin/streamlit run dashboard/app.py                         # http://localhost:8501
```

### 4. Snowflake path
1. `bash scripts/make_keys.sh`; paste the public key into step 6 of `snowflake/00_setup.sql`; run it in Snowsight.
2. Start Kafka Connect and register the connector:
   ```bash
   docker compose -f local/docker-compose.yml --profile snowflake up -d --build kafka-connect
   bash scripts/register_snowflake_connector.sh                  # wait ~1 min after start
   ```
3. Run `01_silver.sql`, `02_gold.sql`, `03_semantic_view.sql`, `04_agent.sql`, `05_data_quality.sql` in order.

### 5. Checks and agents
```bash
.venv/bin/pip install snowflake-connector-python "psycopg[binary]" -r agents/ops/requirements.txt
.venv/bin/python scripts/reconcile.py            # Postgres vs Snowflake
.venv/bin/python agents/ops/ops_agent.py         # A3 report (add --no-ai for rules only)
```
In the dashboard, ask **"Why did revenue drop in West?"** after running the producer with `--drop-region West` for ~10 minutes.

## Tests that prove the design

- **Crash test:** `docker stop flink-taskmanager`, wait 2 min, `docker start flink-taskmanager`. Flink restores from its last checkpoint and replays; upserts overwrite. No missing or doubled minutes.
- **Reconcile:** 55 rows compared, **0** order/cancel mismatches, **0** missing rows, Postgres revenue **+2.6%** (Flink still counts duplicate events in revenue; silver removes them).
- **Drop alert:** `--drop-region West` skips 70% of West orders; the dashboard warns within 1–2 minutes and the agent explains it.
- **Ops agent:** with all dynamic tables suspended, the rules alone reported "bronze is fresh but silver is 83 min behind, and these dynamic tables are SUSPENDED".

## Turn it off (save credits)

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
Use `RESUME` to turn them back on. The warehouse suspends after 60 s idle; a resource monitor stops it at 5 credits/month.

## Problems we hit (and fixes)

| Symptom | Cause | Fix |
|---|---|---|
| `pip install apache-flink` fails: `Include folder should be at '/opt/java/openjdk/include'` | `pemja` has no ARM wheel; the Flink image has only a JRE | Dockerfile adds build tools + the matching JDK for that step |
| `Could not start the JobMaster` | Checkpoint volume owned by root | Dockerfile creates `/tmp/flink-checkpoints` owned by `flink` |
| `NoSuchFileException: /tmp/pyflink/.../job.py` | Docker Desktop didn't see the replaced `job.py` in the shared folder | `docker cp flink/job.py flink-jobmanager:/tmp/job.py`, run `-py /tmp/job.py` |
| `SQL parse failed. Encountered "method"` | `METHOD` is reserved in Flink SQL | Backticks: `` `method` `` |
| `relation "flagged_orders" does not exist` | New table not created on the existing database | Run `postgres/02_flagged_orders.sql` |
| psql: `syntax error at or near "pwd"` | Earlier text left in psql's buffer | `\r` to clear |
| `curl: (56) Recv failure` registering the connector | Kafka Connect still starting | Wait ~1 minute, rerun |
| Semantic view: `Cyclic reference of expressions` | A metric named like a column | No logical name equals a column name |
| `Connection 'default' not found` | Snowflake connection has another name | Scripts use `myconn`; override with `SNOWFLAKE_CONNECTION` |
| `SNOWFLAKE.CORTEX.COMPLETE is not available on this account` | New accounts can't use legacy Cortex functions | Use `AI_COMPLETE` |
| DQ `freshness_minutes` FAIL, silver 80+ min behind | Dynamic tables left suspended | `ALTER DYNAMIC TABLE ... RESUME` (the ops agent spots this) |

## Design decisions

- **Two consumer groups, one topic:** the live view and the warehouse never block each other.
- **Upserts everywhere:** at-least-once delivery plus a key makes replays safe.
- **Live view is fast and close; the warehouse is exact:** the reconcile shows and explains the gap.
- **No model in the stream:** the large-order flag is a plain rule. See [agents/enrich/README.md](agents/enrich/README.md).
- **AI on governed data only:** the insight agent reads the semantic view; numbers come from SQL; it states data freshness.
- **Ops agent is read-only:** it explains and suggests; people decide.

## Next

**AWS + GitHub Actions:** Terraform for MSK, Managed Service for Apache Flink, RDS for PostgreSQL and MSK Connect;
CI on pull requests, deploy to dev on merge, smoke test, prod with approval, and a manual destroy workflow.
