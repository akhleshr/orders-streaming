-- =====================================================================
-- GOLD: business-ready facts and dimensions.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ORDERS_WH;
USE SCHEMA ORDERS_STREAMING.GOLD;

-- Small lookup tables (plain tables; the producer uses these values)
CREATE OR REPLACE TABLE DIM_PRODUCT (product STRING PRIMARY KEY, category STRING, unit_price NUMBER(12,2));
INSERT INTO DIM_PRODUCT VALUES
  ('Laptop','Computers',1200.00), ('Phone','Mobile',800.00), ('Headphones','Audio',150.00),
  ('Watch','Wearables',350.00), ('Charger','Accessories',25.00);

CREATE OR REPLACE TABLE DIM_REGION (region STRING PRIMARY KEY, region_manager STRING, time_zone STRING);
INSERT INTO DIM_REGION VALUES
  ('East','Sample manager A','America/New_York'), ('Central','Sample manager B','America/Chicago'),
  ('South','Sample manager C','America/Chicago'), ('West','Sample manager D','America/Los_Angeles');

-- Per minute and region, from events: same meaning as the Flink/Postgres table, for reconciling.
-- Orders = placed events in that minute; cancels = cancel events in that minute.
CREATE OR REPLACE DYNAMIC TABLE FCT_ORDERS_MINUTE
  TARGET_LAG = '5 minutes'
  WAREHOUSE = ORDERS_WH
AS
SELECT
    DATE_TRUNC('minute', event_time_utc)                 AS minute_start_utc,
    region,
    COUNT_IF(status = 'placed')                          AS orders,
    SUM(IFF(status = 'placed', amount, 0))               AS revenue,
    COUNT_IF(status = 'cancelled')                       AS cancels
FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS
GROUP BY 1, 2;

-- Per day, region and product, from orders: what the business reads.
CREATE OR REPLACE DYNAMIC TABLE FCT_ORDERS_DAILY
  TARGET_LAG = '5 minutes'
  WAREHOUSE = ORDERS_WH
AS
SELECT
    placed_at_utc::DATE                                  AS order_date,
    region,
    product,
    COUNT(*)                                             AS orders,
    COUNT_IF(status = 'cancelled')                       AS cancelled_orders,
    SUM(amount)                                          AS gross_revenue,
    SUM(IFF(status = 'cancelled', 0, amount))            AS net_revenue
FROM ORDERS_STREAMING.SILVER.ORDERS
WHERE placed_at_utc IS NOT NULL
GROUP BY 1, 2, 3;

-- Checks
SELECT * FROM FCT_ORDERS_MINUTE ORDER BY minute_start_utc DESC, region LIMIT 8;
SELECT region, SUM(orders) orders, SUM(net_revenue) net_revenue,
       ROUND(SUM(cancelled_orders) / NULLIF(SUM(orders),0) * 100, 1) AS cancel_rate_pct
FROM FCT_ORDERS_DAILY GROUP BY region ORDER BY net_revenue DESC;
