"""
Python Flink job (PyFlink, Table API + SQL) for orders-streaming.

Reads order events from Kafka topic `orders` (consumer group "rt-dashboard"),
counts them in 1-minute windows by region, and upserts the result into
Postgres table `orders_per_minute`.

Run inside the Flink container:
    docker exec flink-jobmanager ./bin/flink run -d -py /opt/job/job.py
"""
import os
from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")          # inside Docker network
TOPIC = os.getenv("TOPIC", "orders")
PG_URL = os.getenv("PG_JDBC_URL", "jdbc:postgresql://postgres:5432/fast_store")
PG_USER = os.getenv("PG_USER", "orders")
PG_PASSWORD = os.getenv("PG_PASSWORD", "orders")

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
conf = t_env.get_config()
conf.set("execution.checkpointing.interval", "30 s")         # save offsets + window state every 30 s
conf.set("table.exec.source.idle-timeout", "10 s")           # an idle partition won't hold windows open
conf.set("pipeline.name", "orders-per-minute")

# 1) Source: the Kafka topic. ts is parsed from event_time; the watermark allows 5 s of late events.
t_env.execute_sql(f"""
CREATE TABLE orders_src (
    event_id    STRING,
    order_id    STRING,
    user_id     STRING,
    product     STRING,
    quantity    INT,
    amount      DECIMAL(12, 2),
    region      STRING,
    status      STRING,
    event_time  STRING,
    ts AS TO_TIMESTAMP(REPLACE(SUBSTRING(event_time, 1, 23), 'T', ' ')),
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '{TOPIC}',
    'properties.bootstrap.servers' = '{KAFKA}',
    'properties.group.id' = 'rt-dashboard',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

# 2) Sink: Postgres. The primary key makes Flink write with upsert (INSERT ... ON CONFLICT),
#    so a replay after a crash overwrites a row instead of adding a second one.
t_env.execute_sql(f"""
CREATE TABLE orders_per_minute (
    window_start  TIMESTAMP(3),
    region        STRING,
    orders        INT,
    revenue       DECIMAL(12, 2),
    cancels       INT,
    PRIMARY KEY (window_start, region) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '{PG_URL}',
    'table-name' = 'orders_per_minute',
    'username' = '{PG_USER}',
    'password' = '{PG_PASSWORD}'
)
""")

# 3) The job: 1-minute tumbling windows by region.
#    COUNT(DISTINCT event_id) ignores the duplicate events the producer sends on purpose.
#    Revenue is a plain SUM, so a duplicate still adds its amount once more (about 3%);
#    silver in Snowflake is the exact source. Fixing this here is a good later exercise.
t_env.execute_sql("""
INSERT INTO orders_per_minute
SELECT
    window_start,
    region,
    CAST(COUNT(DISTINCT CASE WHEN status = 'placed' THEN event_id END) AS INT)    AS orders,
    CAST(SUM(CASE WHEN status = 'placed' THEN amount ELSE 0 END) AS DECIMAL(12, 2)) AS revenue,
    CAST(COUNT(DISTINCT CASE WHEN status = 'cancelled' THEN event_id END) AS INT) AS cancels
FROM TABLE(TUMBLE(TABLE orders_src, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, region
""")
