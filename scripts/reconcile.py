"""
Reconcile the two paths: Flink -> Postgres vs Kafka Connect -> Snowflake.

Compares orders, cancels and revenue per minute and region for recent complete minutes.
Expected: orders and cancels match exactly; Postgres revenue is about 3% higher,
because the Flink job doesn't remove duplicate events from revenue yet (silver does).

Run:
    .venv/bin/pip install "snowflake-connector-python" "psycopg[binary]"
    .venv/bin/python scripts/reconcile.py            # uses $SNOWFLAKE_CONNECTION from .env
    SNOWFLAKE_CONNECTION=myconn .venv/bin/python scripts/reconcile.py
"""
import os
import psycopg
import snowflake.connector

MINUTES = int(os.getenv("MINUTES", "30"))
PG_URL = os.getenv("FAST_STORE_URL", "postgresql://orders:orders@localhost:5432/fast_store")

# --- Snowflake side (signs in with your own connection, e.g. browser OAuth) ---
conn_name = os.getenv("SNOWFLAKE_CONNECTION")   # name in ~/.snowflake/connections.toml (set in .env)
if not conn_name:
    raise SystemExit("Set SNOWFLAKE_CONNECTION (see .env.example and README), then: set -a && source .env && set +a")
sf = snowflake.connector.connect(connection_name=conn_name)
cur = sf.cursor()
cur.execute("USE WAREHOUSE ORDERS_WH")
cur.execute("""
    SELECT minute_start_utc, region, orders, cancels, revenue
    FROM ORDERS_STREAMING.GOLD.FCT_ORDERS_MINUTE
    WHERE minute_start_utc >= DATEADD(minute, -%s,
          (SELECT DATE_TRUNC('minute', MAX(event_time_utc)) FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS))
      AND minute_start_utc <  (SELECT DATE_TRUNC('minute', MAX(event_time_utc)) FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS)
""", (MINUTES,))
snow = {(r[0].replace(tzinfo=None), r[1]): (int(r[2]), int(r[3]), float(r[4])) for r in cur.fetchall()}
sf.close()

# --- Postgres side ---
with psycopg.connect(PG_URL) as pg, pg.cursor() as pc:
    pc.execute("SET TIME ZONE 'UTC'")
    pc.execute("SELECT window_start, region, orders, cancels, revenue FROM orders_per_minute")
    post = {(r[0].replace(tzinfo=None), r[1]): (int(r[2]), int(r[3]), float(r[4])) for r in pc.fetchall()}

keys = sorted(k for k in snow if k in post)
missing = sorted(k for k in snow if k not in post)
bad = [k for k in keys if snow[k][0] != post[k][0] or snow[k][1] != post[k][1]]
rev_s = sum(snow[k][2] for k in keys)
rev_p = sum(post[k][2] for k in keys)

print(f"Compared {len(keys)} minute+region rows (last {MINUTES} complete minutes in Snowflake)")
print(f"Orders/cancels mismatches: {len(bad)}")
for k in bad[:10]:
    print(f"  {k[0]:%H:%M} {k[1]:8}  snowflake={snow[k][:2]}  postgres={post[k][:2]}")
print(f"Rows in Snowflake but not Postgres: {len(missing)}")
if rev_s:
    print(f"Revenue: snowflake={rev_s:,.2f}  postgres={rev_p:,.2f}  diff={(rev_p / rev_s - 1) * 100:+.1f}% "
          "(expected about +3%: duplicates still counted in Flink revenue)")
