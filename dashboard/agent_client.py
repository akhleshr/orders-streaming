"""
Calls the Snowflake insight agent (A2) with SQL: SNOWFLAKE.CORTEX.DATA_AGENT_RUN.
Signs in with your own Snowflake connection (browser OAuth), the same one reconcile.py uses.
"""
import json
import os

AGENT = os.getenv("INSIGHT_AGENT", "ORDERS_STREAMING.GOLD.ORDERS_INSIGHT_AGENT")
CONNECTION = os.getenv("SNOWFLAKE_CONNECTION", "")


def connect():
    import snowflake.connector
    if not CONNECTION:
        raise RuntimeError("Set SNOWFLAKE_CONNECTION in .env and restart the dashboard (see README)")
    conn = snowflake.connector.connect(connection_name=CONNECTION)
    conn.cursor().execute("USE WAREHOUSE ORDERS_WH")
    return conn


def _find(obj, key, found):
    """Collect every value stored under `key` anywhere in a JSON object."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == key and isinstance(v, str):
                found.append(v)
            else:
                _find(v, key, found)
    elif isinstance(obj, list):
        for v in obj:
            _find(v, key, found)
    return found


def ask(conn, question: str) -> dict:
    body = {"messages": [{"role": "user", "content": [{"type": "text", "text": question}]}]}
    cur = conn.cursor()
    cur.execute("SELECT SNOWFLAKE.CORTEX.DATA_AGENT_RUN(%s, %s)", (AGENT, json.dumps(body)))
    raw = json.loads(cur.fetchone()[0])
    content = raw.get("content") or raw.get("message", {}).get("content", [])
    texts = [c.get("text", "") for c in content if isinstance(c, dict) and c.get("type") == "text"]
    return {
        "answer": "\n\n".join(t for t in texts if t) or "(no text in the response; see raw response)",
        "sql": _find(raw, "sql", []),
        "raw": raw,
    }
