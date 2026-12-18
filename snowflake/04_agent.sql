-- =====================================================================
-- A2: Insight agent ("Ask why")
--  1) a 5-minute table by region AND product, so the agent can explain recent drops
--  2) the semantic view, now with that table too (replaces ORDERS_SV from 03)
--  3) a freshness function the agent calls first
--  4) the Cortex Agent
-- Run as SYSADMIN, top to bottom, after 01-03.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ORDERS_WH;
USE SCHEMA ORDERS_STREAMING.GOLD;

-- 1) 5-minute buckets by region and product (from deduped events)
CREATE OR REPLACE DYNAMIC TABLE FCT_ORDERS_5MIN
  TARGET_LAG = '5 minutes'
  WAREHOUSE = ORDERS_WH
AS
SELECT
    TIME_SLICE(event_time_utc, 5, 'MINUTE')     AS bucket_start_utc,
    region,
    product,
    COUNT_IF(status = 'placed')                  AS orders,
    SUM(IFF(status = 'placed', amount, 0))       AS revenue,
    COUNT_IF(status = 'cancelled')               AS cancels
FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS
GROUP BY 1, 2, 3;

-- 2) Semantic view: daily table (from 03) + the new 5-minute table.
--    Rule: no logical name equals a column name (avoids the "cyclic reference" error).
CREATE OR REPLACE SEMANTIC VIEW ORDERS_SV
  TABLES (
    daily    AS ORDERS_STREAMING.GOLD.FCT_ORDERS_DAILY PRIMARY KEY (order_date, region, product)
             COMMENT = 'Orders per UTC day, region and product. Use for days, weeks, months.',
    recent   AS ORDERS_STREAMING.GOLD.FCT_ORDERS_5MIN  PRIMARY KEY (bucket_start_utc, region, product)
             COMMENT = 'Orders per 5-minute bucket (UTC), region and product. Use for the last hours, "now", "just now", "suddenly".',
    regions  AS ORDERS_STREAMING.GOLD.DIM_REGION  PRIMARY KEY (region),
    products AS ORDERS_STREAMING.GOLD.DIM_PRODUCT PRIMARY KEY (product)
  )
  RELATIONSHIPS (
    daily_to_region   AS daily (region)   REFERENCES regions,
    daily_to_product  AS daily (product)  REFERENCES products,
    recent_to_region  AS recent (region)  REFERENCES regions,
    recent_to_product AS recent (product) REFERENCES products
  )
  FACTS (
    daily.orders_count     AS orders,
    daily.cancelled_count  AS cancelled_orders,
    daily.gross_amount     AS gross_revenue,
    daily.net_amount       AS net_revenue,
    recent.r_orders_count  AS orders,
    recent.r_revenue_amt   AS revenue,
    recent.r_cancel_count  AS cancels
  )
  DIMENSIONS (
    daily.order_day        AS order_date       WITH SYNONYMS = ('day', 'date', 'order date') COMMENT = 'UTC day the order was placed',
    recent.time_bucket     AS bucket_start_utc WITH SYNONYMS = ('time', 'minute', '5 minutes') COMMENT = 'Start of the 5-minute bucket, UTC',
    regions.region_name    AS region           WITH SYNONYMS = ('region', 'area', 'market'),
    products.product_name  AS product          WITH SYNONYMS = ('product', 'item', 'sku'),
    products.product_category AS category      WITH SYNONYMS = ('category')
  )
  METRICS (
    daily.total_orders        AS SUM(daily.orders_count)    WITH SYNONYMS = ('number of orders', 'order count'),
    daily.total_cancellations AS SUM(daily.cancelled_count) WITH SYNONYMS = ('cancellations', 'cancels'),
    daily.total_gross_revenue AS SUM(daily.gross_amount)    COMMENT = 'All placed orders, before cancels',
    daily.total_net_revenue   AS SUM(daily.net_amount)      WITH SYNONYMS = ('revenue', 'sales')
                              COMMENT = 'Daily revenue after removing cancelled orders. Default meaning of revenue for days and longer.',
    daily.cancel_rate         AS DIV0(SUM(daily.cancelled_count), SUM(daily.orders_count))
                              WITH SYNONYMS = ('cancellation rate') COMMENT = 'Share of orders cancelled, 0 to 1',
    recent.recent_orders        AS SUM(recent.r_orders_count) COMMENT = 'Orders placed in the 5-minute buckets',
    recent.recent_revenue       AS SUM(recent.r_revenue_amt)  COMMENT = 'Revenue of orders placed in the buckets (before cancels). Use for recent changes.',
    recent.recent_cancellations AS SUM(recent.r_cancel_count) COMMENT = 'Cancel events in the buckets'
  )
  COMMENT = 'Orders streaming: orders, revenue and cancels by time, region and product';

-- 3) Freshness: how current is the data? The agent calls this before answering.
CREATE OR REPLACE FUNCTION GET_DATA_FRESHNESS()
  RETURNS OBJECT
  COMMENT = 'Latest event time in silver (UTC) and how many minutes behind now it is'
AS
$$
  SELECT OBJECT_CONSTRUCT(
    'latest_event_utc', TO_VARCHAR(MAX(event_time_utc), 'YYYY-MM-DD HH24:MI:SS'),
    'minutes_behind_now', DATEDIFF('minute', MAX(event_time_utc),
                                   CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
  )
  FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS
$$;

SELECT GET_DATA_FRESHNESS();   -- check

-- 4) The agent. No model is named, so Snowflake picks one.
--    If you get a model/region error, run (as ACCOUNTADMIN):
--      ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION = 'ANY_REGION';
CREATE OR REPLACE AGENT ORDERS_INSIGHT_AGENT
  COMMENT = 'Answers why orders or revenue changed, from GOLD via ORDERS_SV'
  FROM SPECIFICATION
$$
instructions:
  orchestration: >
    Always call data_freshness first. Treat its latest_event_utc as "now" for words like
    now, just now, last hour or today. All times are UTC.
    For the last few hours use the 5-minute data; for days, weeks or months use the daily data.
    To explain a change, compare the recent period with the period just before it of the same length,
    then break the change down by region, then by product, and check cancellations.
  response: >
    Answer in 3 to 5 short sentences of plain English. Lead with the main cause.
    Give the numbers (before and after, and percent change) and the time window you compared, in UTC.
    End with: "Data is current to <latest_event_utc> UTC."
    Only state numbers that come from tool results. If the data can't answer, say so.
  sample_questions:
    - question: "Why did revenue drop in West?"
    - question: "Which product sells the most today?"
    - question: "What is the cancel rate by region today?"
tools:
  - tool_spec:
      type: "cortex_analyst_text_to_sql"
      name: "orders_data"
      description: >
        Orders, revenue and cancellations by time, region and product.
        5-minute buckets for recent changes; daily totals (net revenue after cancels) for longer periods.
  - tool_spec:
      type: "generic"
      name: "data_freshness"
      description: "Returns the latest event time loaded (UTC) and how many minutes behind now it is."
      input_schema:
        type: "object"
        properties: {}
tool_resources:
  orders_data:
    semantic_view: "ORDERS_STREAMING.GOLD.ORDERS_SV"
    execution_environment:
      type: "warehouse"
      warehouse: "ORDERS_WH"
  data_freshness:
    type: "function"
    identifier: "ORDERS_STREAMING.GOLD.GET_DATA_FRESHNESS"
    execution_environment:
      type: "warehouse"
      warehouse: "ORDERS_WH"
$$;

-- 5) Try it from SQL (no dashboard needed)
SELECT TRY_PARSE_JSON(
  SNOWFLAKE.CORTEX.DATA_AGENT_RUN(
    'ORDERS_STREAMING.GOLD.ORDERS_INSIGHT_AGENT',
    $${"messages":[{"role":"user","content":[{"type":"text","text":"Why did revenue drop in West?"}]}]}$$
  )
) AS response;
