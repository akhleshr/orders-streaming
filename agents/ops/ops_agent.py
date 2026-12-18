"""
A3: Ops agent for orders-streaming (read-only).

1) Gathers facts from every part of the pipeline (nothing is changed):
   - Snowflake: data quality results, dynamic table states, refresh errors, bronze/silver freshness, DQ task state
   - Kafka Connect: Snowflake connector status
   - Flink: job states
   - Kafka: consumer lag for Flink and the connector
   - Postgres: latest minute written by Flink
   - Docker: recent ERROR lines from the Flink and Connect containers
2) Applies simple rules to point at the likely problem (works even with no AI).
3. Asks a Snowflake Cortex model (AI_COMPLETE) to explain it in plain English and propose fixes.
   The agent never runs a fix; a person decides.

Run (from the repo root):
    .venv/bin/pip install -r agents/ops/requirements.txt
    .venv/bin/python agents/ops/ops_agent.py              # full report with AI explanation
    .venv/bin/python agents/ops/ops_agent.py --no-ai      # facts + rule hints only
"""
import argparse
import json
import os
import subprocess
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

SF_CONNECTION = os.getenv("SNOWFLAKE_CONNECTION", "")
PG_URL = os.getenv("FAST_STORE_URL", "postgresql://orders:orders@localhost:5432/fast_store")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
CONNECT_URL = os.getenv("CONNECT_URL", "http://localhost:8083")
FLINK_URL = os.getenv("FLINK_URL", "http://localhost:8081")
TOPIC = "orders"
CONNECTOR = "ORDERS_SNOWFLAKE_SINK"
GROUPS = {"flink": "rt-dashboard", "snowflake_connector": f"connect-{CONNECTOR}"}
# Tried in order until one is available in your account/region.
MODELS = [m for m in os.getenv("OPS_MODELS", "claude-sonnet-4-5,claude-3-7-sonnet,llama3.3-70b,mistral-large2").split(",") if m]


def now_utc():
    return datetime.now(timezone.utc)


def minutes_since(ts):
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return round((now_utc() - ts).total_seconds() / 60, 1)


def safe(fn):
    """Run one fact-gathering step; record the error instead of crashing."""
    try:
        return fn()
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"[:300]}


def http_json(url):
    with urllib.request.urlopen(url, timeout=5) as r:
        return json.loads(r.read())


# ---------------- fact gathering (read-only) ----------------
def snowflake_facts(conn):
    cur = conn.cursor()
    cur.execute("USE WAREHOUSE ORDERS_WH")
    cur.execute("USE DATABASE ORDERS_STREAMING")
    facts = {}

    def rows(sql):
        cur.execute(sql)
        cols = [d[0].lower() for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    facts["dq_checks"] = safe(lambda: [
        {k: (str(v) if k == "run_at" else v) for k, v in r.items()}
        for r in rows("SELECT run_at, check_name, observed, rule, status, details FROM OPS.DQ_LATEST ORDER BY status, check_name")])
    facts["dynamic_tables"] = safe(lambda: [
        {"name": f"{r['schema_name']}.{r['name']}", "scheduling_state": r.get("scheduling_state"),
         "target_lag": r.get("target_lag"), "data_timestamp": str(r.get("data_timestamp"))}
        for r in rows("SHOW DYNAMIC TABLES IN DATABASE ORDERS_STREAMING")])
    facts["refresh_errors"] = safe(lambda: [
        {k: str(v) for k, v in r.items()}
        for r in rows("""SELECT name, state, state_message, refresh_start_time
                         FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
                              NAME_PREFIX => 'ORDERS_STREAMING.', ERROR_ONLY => TRUE))
                         ORDER BY refresh_start_time DESC LIMIT 5""")])

    def fresh():
        b = rows("SELECT MAX(TO_TIMESTAMP_NTZ(LEFT(RECORD_CONTENT:event_time::STRING, 23))) AS t FROM BRONZE.RAW_ORDER_EVENTS")[0]["t"]
        s = rows("SELECT MAX(event_time_utc) AS t FROM SILVER.ORDER_EVENTS")[0]["t"]
        return {"bronze_latest_utc": str(b), "bronze_minutes_behind": minutes_since(b),
                "silver_latest_utc": str(s), "silver_minutes_behind": minutes_since(s)}
    facts["freshness"] = safe(fresh)
    facts["dq_task"] = safe(lambda: [{"name": r["name"], "state": r["state"]}
                                     for r in rows("SHOW TASKS IN SCHEMA ORDERS_STREAMING.OPS")])
    return facts


def connector_facts():
    s = http_json(f"{CONNECT_URL}/connectors/{CONNECTOR}/status")
    return {"connector_state": s.get("connector", {}).get("state"),
            "tasks": [{"id": t.get("id"), "state": t.get("state"), "trace": (t.get("trace") or "")[:300]}
                      for t in s.get("tasks", [])]}


def flink_facts():
    jobs = http_json(f"{FLINK_URL}/jobs/overview").get("jobs", [])
    return [{"name": j.get("name"), "state": j.get("state")} for j in jobs if j.get("state") != "CANCELED"][:5]


def kafka_lag_facts():
    from confluent_kafka import Consumer, TopicPartition
    out = {}
    for label, group in GROUPS.items():
        c = Consumer({"bootstrap.servers": KAFKA, "group.id": group, "enable.auto.commit": False})
        try:
            parts = [TopicPartition(TOPIC, p) for p in c.list_topics(TOPIC, timeout=5).topics[TOPIC].partitions]
            lag, end_total = 0, 0
            for tp in c.committed(parts, timeout=5):
                low, high = c.get_watermark_offsets(tp, timeout=5)
                lag += max(high - (tp.offset if tp.offset >= 0 else low), 0)
                end_total += high
            out[label] = {"group": group, "lag_events": lag, "topic_end_offset_total": end_total}
        finally:
            c.close()
    return out


def postgres_facts():
    import psycopg
    with psycopg.connect(PG_URL) as pg, pg.cursor() as cur:
        cur.execute("SELECT max(window_start) FROM orders_per_minute")
        t = cur.fetchone()[0]
    return {"latest_minute_written": str(t), "minutes_behind": minutes_since(t)}


def docker_error_lines():
    out = {}
    for name in ["flink-jobmanager", "flink-taskmanager", "kafka-connect"]:
        r = subprocess.run(["docker", "logs", "--since", "30m", name], capture_output=True, text=True, timeout=20)
        lines = [l for l in (r.stdout + r.stderr).splitlines() if " ERROR " in l or "Exception" in l]
        out[name] = lines[-5:]
    return out


# ---------------- rules: point at the likely problem without AI ----------------
def rule_hints(f):
    h = []
    conn = f.get("kafka_connect", {})
    if isinstance(conn, dict) and conn.get("error"):
        h.append("Kafka Connect is not reachable on port 8083 (container stopped or still starting).")
    elif conn.get("connector_state") != "RUNNING" or any(t["state"] != "RUNNING" for t in conn.get("tasks", [])):
        h.append(f"Snowflake connector is not healthy: {conn.get('connector_state')} {[t['state'] for t in conn.get('tasks', [])]}.")

    fr = f.get("snowflake", {}).get("freshness", {})
    b, s = fr.get("bronze_minutes_behind"), fr.get("silver_minutes_behind")
    dts = f.get("snowflake", {}).get("dynamic_tables", [])
    suspended = [d["name"] for d in dts if isinstance(d, dict) and str(d.get("scheduling_state", "")).upper() == "SUSPENDED"]
    if b is not None and b > 10:
        h.append(f"Bronze is {b} min behind: new events are not reaching Snowflake (producer stopped, Kafka, or the connector).")
    if b is not None and b <= 10 and s is not None and s > 10:
        if suspended:
            h.append(f"Bronze is fresh but silver is {s} min behind, and these dynamic tables are SUSPENDED: {suspended}.")
        elif f.get("snowflake", {}).get("refresh_errors"):
            h.append(f"Bronze is fresh but silver is {s} min behind, and dynamic table refreshes are failing.")
        else:
            h.append(f"Bronze is fresh but silver is {s} min behind; dynamic tables may be waiting for the next refresh.")

    jobs = f.get("flink", [])
    if isinstance(jobs, dict) and jobs.get("error"):
        h.append("Flink REST API is not reachable on port 8081.")
    elif not any(j["state"] == "RUNNING" for j in jobs):
        h.append(f"No Flink job is RUNNING: {jobs}.")
    pg = f.get("postgres", {})
    if pg.get("minutes_behind") is not None and pg["minutes_behind"] > 5:
        h.append(f"Postgres latest minute is {pg['minutes_behind']} min old: the Flink job is not writing.")
    lag = f.get("kafka_lag", {})
    for label, v in (lag.items() if isinstance(lag, dict) and not lag.get("error") else []):
        if v["lag_events"] > 5000:
            h.append(f"{label} is {v['lag_events']} events behind in Kafka.")
    for c in f.get("snowflake", {}).get("dq_checks", []) or []:
        if isinstance(c, dict) and c.get("status") == "FAIL":
            h.append(f"DQ check FAILED: {c['check_name']} = {c['observed']} (rule {c['rule']}) {c.get('details') or ''}".strip())
    return h or ["No problems found by the rules."]


# ---------------- AI explanation (Snowflake Cortex) ----------------
PROMPT = """You are an on-call data engineer for a small streaming pipeline:
producer -> Kafka topic "orders" -> (1) Flink job -> Postgres -> live dashboard, and
(2) Kafka Connect Snowflake connector -> BRONZE -> SILVER/GOLD dynamic tables -> semantic view and agent.
Data quality checks run every 5 minutes in Snowflake (OPS.DQ_RESULTS).

Below are FACTS gathered just now (read-only) and HINTS from simple rules.
Write a short report in plain English with these sections:
1. Status: one line (healthy, degraded, or down).
2. What is wrong: bullets, each pointing to the fact that shows it.
3. Most likely cause.
4. How to fix: exact commands or SQL, in order. These are suggestions; do not say you ran them.
5. How to confirm it is fixed.
Use only the facts given. If something is unknown, say so. If everything is healthy, say so in one line.

HINTS:
{hints}

FACTS (JSON):
{facts}
"""


def explain(conn, facts, hints):
    prompt = PROMPT.format(hints="\n".join(f"- {h}" for h in hints), facts=json.dumps(facts, default=str, indent=1)[:12000])
    cur = conn.cursor()
    last_error = None
    for model in MODELS:
        try:
            cur.execute("SELECT AI_COMPLETE(%s, %s)", (model, prompt))   # AI_COMPLETE replaces the legacy CORTEX.COMPLETE
            return model, cur.fetchone()[0]
        except Exception as e:
            last_error = e
    return None, f"(AI explanation unavailable: {last_error})"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-ai", action="store_true", help="facts and rule hints only")
    args = ap.parse_args()

    if not SF_CONNECTION:
        raise SystemExit("Set SNOWFLAKE_CONNECTION (see .env.example and README), then: set -a && source .env && set +a")
    import snowflake.connector
    conn = snowflake.connector.connect(connection_name=SF_CONNECTION)
    try:
        facts = {
            "checked_at_utc": now_utc().strftime("%Y-%m-%d %H:%M:%S"),
            "snowflake": safe(lambda: snowflake_facts(conn)),
            "kafka_connect": safe(connector_facts),
            "flink": safe(flink_facts),
            "kafka_lag": safe(kafka_lag_facts),
            "postgres": safe(postgres_facts),
            "docker_errors": safe(docker_error_lines),
        }
        hints = rule_hints(facts)
        print("=== Rule hints ===")
        for h in hints:
            print(f"- {h}")
        report = f"# Ops report {facts['checked_at_utc']} UTC\n\n## Rule hints\n" + "\n".join(f"- {h}" for h in hints)
        if not args.no_ai:
            model, text = explain(conn, facts, hints)
            print(f"\n=== AI explanation ({model}) ===\n{text}")
            report += f"\n\n## AI explanation ({model})\n\n{text}"
        report += "\n\n## Facts\n\n```json\n" + json.dumps(facts, default=str, indent=1) + "\n```\n"
        out = Path("reports") / f"ops_report_{now_utc():%Y%m%d_%H%M%S}.md"
        out.parent.mkdir(exist_ok=True)
        out.write_text(report)
        print(f"\nSaved: {out}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
