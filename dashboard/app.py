"""
Live orders dashboard (Streamlit).

Reads the per-minute numbers that the Flink job writes to Postgres (orders_per_minute)
and refreshes every 5 seconds. Also shows Kafka consumer lag for the Flink job.

Run on your Mac:
    .venv/bin/streamlit run dashboard/app.py
"""
import os

import pandas as pd
import psycopg
import streamlit as st

PG_URL = os.getenv("FAST_STORE_URL", "postgresql://orders:orders@localhost:5432/fast_store")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "orders")
FLINK_GROUP = "rt-dashboard"        # the Flink job's consumer group
DROP_ALERT = 0.30                   # alert when a region's revenue is 30% below its recent average

st.set_page_config(page_title="Orders live", layout="wide")


@st.cache_resource
def pg():
    return psycopg.connect(PG_URL, autocommit=True)


def load_minutes(minutes: int = 61) -> pd.DataFrame:
    sql = """
        SELECT window_start, region, orders, revenue, cancels
        FROM orders_per_minute
        WHERE window_start > (SELECT max(window_start) FROM orders_per_minute) - %s * interval '1 minute'
        ORDER BY window_start, region
    """
    with pg().cursor() as cur:
        cur.execute(sql, (minutes,))
        rows = cur.fetchall()
        cols = [d.name for d in cur.description]
    df = pd.DataFrame(rows, columns=cols)
    if not df.empty:
        df["revenue"] = df["revenue"].astype(float)
    return df


@st.cache_resource
def lag_consumer():
    from confluent_kafka import Consumer
    # Same group id as Flink, but we never subscribe: we only read its committed offsets.
    return Consumer({"bootstrap.servers": KAFKA, "group.id": FLINK_GROUP, "enable.auto.commit": False})


def consumer_lag():
    """Events in Kafka that the Flink job hasn't committed yet (it commits on each checkpoint)."""
    try:
        from confluent_kafka import TopicPartition
        c = lag_consumer()
        md = c.list_topics(TOPIC, timeout=5)
        parts = [TopicPartition(TOPIC, p) for p in md.topics[TOPIC].partitions]
        total = 0
        for tp in c.committed(parts, timeout=5):
            low, high = c.get_watermark_offsets(tp, timeout=5)
            done = tp.offset if tp.offset >= 0 else low
            total += max(high - done, 0)
        return total
    except Exception:
        return None


st.title("Orders live")


@st.fragment(run_every=5)
def live():
    df = load_minutes()
    if df.empty:
        st.info("No data yet. Is the Flink job running and the producer sending?")
        return

    by_min = df.groupby("window_start")[["orders", "revenue", "cancels"]].sum().sort_index()
    last, prev = by_min.iloc[-1], (by_min.iloc[-2] if len(by_min) > 1 else by_min.iloc[-1])
    last_min = by_min.index[-1]
    st.caption(f"Refreshes every 5 s · latest complete minute {last_min:%H:%M} UTC")

    # Drop alert: each region's latest minute vs its average over the 15 minutes before
    latest = df[df.window_start == last_min].set_index("region")["revenue"]
    recent = df[(df.window_start < last_min) & (df.window_start >= last_min - pd.Timedelta(minutes=15))]
    base = recent.groupby("region")["revenue"].mean()
    for region, rev in latest.items():
        if region in base and base[region] > 0 and rev < base[region] * (1 - DROP_ALERT):
            pct = (1 - rev / base[region]) * 100
            st.warning(f"Revenue in {region} is down {pct:.0f}% vs its last 15-minute average")

    lag = consumer_lag()
    cancel_rate = last.cancels / last.orders * 100 if last.orders else 0
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Orders / min", f"{int(last.orders)}", f"{int(last.orders - prev.orders):+d} vs previous min")
    c2.metric("Revenue / min", f"${last.revenue:,.0f}", f"{last.revenue - prev.revenue:+,.0f}")
    c3.metric("Cancel rate", f"{cancel_rate:.1f}%")
    c4.metric("Flink consumer lag", "n/a" if lag is None else f"{lag:,} events",
              help="Events in Kafka not yet committed by the Flink job. Flink commits on each checkpoint (every 30 s), so a few hundred is normal.")

    left, right = st.columns([2, 1])
    with left:
        st.subheader("Orders per minute, last 60 min")
        st.line_chart(by_min["orders"])
        st.subheader("Revenue per minute ($)")
        st.line_chart(by_min["revenue"])
    with right:
        st.subheader("Revenue by region, latest minute")
        st.bar_chart(latest.sort_values(ascending=False))

    # Large orders flagged in the stream by the Flink job (business rule, no AI)
    st.subheader("Large orders (2,000+), last 15 minutes")
    try:
        with pg().cursor() as cur:
            cur.execute("""
                SELECT event_time, region, product, quantity, amount
                FROM flagged_orders
                WHERE event_time > (SELECT max(window_start) FROM orders_per_minute) - interval '15 minutes'
                ORDER BY event_time DESC LIMIT 20""")
            rows = cur.fetchall()
        if rows:
            flagged = pd.DataFrame(rows, columns=["time (UTC)", "region", "product", "qty", "amount"])
            st.dataframe(flagged, hide_index=True, use_container_width=True)
        else:
            st.caption("No large orders in the last 15 minutes.")
    except Exception:
        st.caption("Flagged orders table not found yet. Run postgres/02_flagged_orders.sql.")


live()

st.divider()
st.subheader("Ask why")
st.caption("Answered by the insight agent (A2) in Snowflake, from gold data. First use opens a browser to sign in.")

with st.form("ask_why"):
    question = st.text_input("Question", placeholder="Why did revenue drop in West?")
    asked = st.form_submit_button("Ask")

if asked and question.strip():
    from agent_client import ask, connect

    if "sf_conn" not in st.session_state:
        st.session_state.sf_conn = connect()
    with st.spinner("Asking the agent..."):
        try:
            result = ask(st.session_state.sf_conn, question.strip())
            st.markdown(result["answer"])
            if result["sql"]:
                with st.expander("SQL the agent ran"):
                    for q in result["sql"]:
                        st.code(q, language="sql")
            with st.expander("Raw response"):
                st.json(result["raw"])
        except Exception as e:
            st.error(f"The agent call failed: {e}")
elif asked:
    st.warning("Type a question first.")
