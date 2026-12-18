-- =====================================================================
-- SILVER: clean, typed, de-duplicated. Dynamic tables refresh themselves.
-- Run as SYSADMIN after BRONZE.RAW_ORDER_EVENTS has rows.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ORDERS_WH;
USE SCHEMA ORDERS_STREAMING.SILVER;

-- 1) One row per EVENT. Drops the exact duplicates the producer sends (same event_id).
--    event_time_utc is cut to milliseconds and kept in UTC, the same way Flink reads it,
--    so per-minute numbers line up with Postgres.
CREATE OR REPLACE DYNAMIC TABLE ORDER_EVENTS
  TARGET_LAG = '5 minutes'
  WAREHOUSE = ORDERS_WH
  COMMENT = 'Typed order events from Kafka, duplicates removed'
AS
SELECT
    RECORD_CONTENT:event_id::STRING                                   AS event_id,
    RECORD_CONTENT:order_id::STRING                                   AS order_id,
    RECORD_CONTENT:user_id::STRING                                    AS user_id,
    RECORD_CONTENT:product::STRING                                    AS product,
    RECORD_CONTENT:quantity::INT                                      AS quantity,
    RECORD_CONTENT:amount::NUMBER(12,2)                               AS amount,
    RECORD_CONTENT:region::STRING                                     AS region,
    RECORD_CONTENT:status::STRING                                     AS status,
    TO_TIMESTAMP_NTZ(LEFT(RECORD_CONTENT:event_time::STRING, 23))     AS event_time_utc,
    RECORD_METADATA:partition::INT                                    AS kafka_partition,
    RECORD_METADATA:offset::NUMBER                                    AS kafka_offset
FROM ORDERS_STREAMING.BRONZE.RAW_ORDER_EVENTS
QUALIFY ROW_NUMBER() OVER (PARTITION BY RECORD_CONTENT:event_id::STRING
                           ORDER BY RECORD_METADATA:offset::NUMBER) = 1;

-- 2) One row per ORDER, with its latest status. Cancels update the order instead of adding a row.
CREATE OR REPLACE DYNAMIC TABLE ORDERS
  TARGET_LAG = '5 minutes'
  WAREHOUSE = ORDERS_WH
  COMMENT = 'One row per order with latest status'
AS
SELECT
    order_id,
    ANY_VALUE(user_id)                                   AS user_id,
    ANY_VALUE(product)                                   AS product,
    ANY_VALUE(quantity)                                  AS quantity,
    ANY_VALUE(amount)                                    AS amount,
    ANY_VALUE(region)                                    AS region,
    MIN(IFF(status = 'placed', event_time_utc, NULL))    AS placed_at_utc,
    MAX(IFF(status = 'cancelled', event_time_utc, NULL)) AS cancelled_at_utc,
    IFF(MAX(IFF(status = 'cancelled', 1, 0)) = 1, 'cancelled', 'placed') AS status
FROM ORDER_EVENTS
GROUP BY order_id;

-- Checks
SELECT COUNT(*) AS bronze_rows FROM ORDERS_STREAMING.BRONZE.RAW_ORDER_EVENTS;
SELECT COUNT(*) AS events_after_dedupe FROM ORDER_EVENTS;          -- about 3% fewer than bronze
SELECT status, COUNT(*) AS orders FROM ORDERS GROUP BY status;      -- about 5% cancelled
