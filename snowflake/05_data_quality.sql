-- =====================================================================
-- Data quality checks. A procedure runs 7 checks and appends results to OPS.DQ_RESULTS;
-- a task runs it every 5 minutes. The ops agent (A3) reads these results.
-- Checks look at the last 60 minutes of DATA (ending at the latest event in silver),
-- so they still make sense if the producer is paused.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ORDERS_WH;
CREATE SCHEMA IF NOT EXISTS ORDERS_STREAMING.OPS;
USE SCHEMA ORDERS_STREAMING.OPS;

CREATE TABLE IF NOT EXISTS DQ_RESULTS (
    run_at      TIMESTAMP_LTZ,
    check_name  STRING,
    observed    FLOAT,
    rule        STRING,
    status      STRING,      -- PASS | FAIL
    details     STRING
);

CREATE OR REPLACE PROCEDURE RUN_DQ_CHECKS()
  RETURNS STRING
  LANGUAGE SQL
  EXECUTE AS OWNER
AS
$$
DECLARE
  run_ts TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP();
  failed INT;
BEGIN
  INSERT INTO ORDERS_STREAMING.OPS.DQ_RESULTS (run_at, check_name, observed, rule, status, details)
  WITH bounds AS (
      SELECT MAX(event_time_utc) AS t_end, DATEADD('minute', -60, MAX(event_time_utc)) AS t_start
      FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS
  ),
  ev AS (
      SELECT e.* FROM ORDERS_STREAMING.SILVER.ORDER_EVENTS e, bounds b
      WHERE e.event_time_utc > b.t_start AND e.event_time_utc <= b.t_end
  ),
  br AS (
      SELECT COUNT(*) AS n FROM ORDERS_STREAMING.BRONZE.RAW_ORDER_EVENTS r, bounds b
      WHERE TO_TIMESTAMP_NTZ(LEFT(r.RECORD_CONTENT:event_time::STRING, 23)) > b.t_start
        AND TO_TIMESTAMP_NTZ(LEFT(r.RECORD_CONTENT:event_time::STRING, 23)) <= b.t_end
  ),
  checks AS (
      -- 1) Is data arriving? Minutes since the latest event.
      SELECT 'freshness_minutes' AS check_name,
             DATEDIFF('minute', b.t_end, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ) AS observed,
             '<= 10' AS rule,
             'latest event ' || TO_VARCHAR(b.t_end, 'YYYY-MM-DD HH24:MI') || ' UTC' AS details
      FROM bounds b
      UNION ALL
      -- 2) Duplicate rate between bronze and silver (producer sends ~3% on purpose).
      SELECT 'duplicate_rate',
             ROUND(DIV0(br.n - (SELECT COUNT(*) FROM ev), br.n), 4),
             '<= 0.08',
             'bronze ' || br.n || ' rows, silver ' || (SELECT COUNT(*) FROM ev) || ' events'
      FROM br
      UNION ALL
      -- 3) Amounts must be positive.
      SELECT 'invalid_amount_count', (SELECT COUNT(*) FROM ev WHERE amount IS NULL OR amount <= 0), '= 0', NULL
      UNION ALL
      -- 4) Every region must exist in DIM_REGION.
      SELECT 'unknown_region_count',
             (SELECT COUNT(*) FROM ev WHERE region NOT IN (SELECT region FROM ORDERS_STREAMING.GOLD.DIM_REGION)), '= 0', NULL
      UNION ALL
      -- 5) Every product must exist in DIM_PRODUCT.
      SELECT 'unknown_product_count',
             (SELECT COUNT(*) FROM ev WHERE product NOT IN (SELECT product FROM ORDERS_STREAMING.GOLD.DIM_PRODUCT)), '= 0', NULL
      UNION ALL
      -- 6) A cancel needs its order: cancelled orders with no "placed" event.
      SELECT 'orphan_cancel_count',
             (SELECT COUNT(*) FROM ORDERS_STREAMING.SILVER.ORDERS o, bounds b
              WHERE o.placed_at_utc IS NULL AND o.cancelled_at_utc > b.t_start), '= 0', NULL
      UNION ALL
      -- 7) Did any dynamic table refresh fail or get cancelled in the last hour?
      SELECT 'dt_refresh_failures_1h',
             (SELECT COUNT(*) FROM TABLE(ORDERS_STREAMING.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
                  DATA_TIMESTAMP_START => DATEADD('hour', -1, CURRENT_TIMESTAMP()),
                  NAME_PREFIX => 'ORDERS_STREAMING.',
                  ERROR_ONLY => TRUE))),
             '= 0', NULL
  )
  SELECT :run_ts, check_name, observed, rule,
         CASE
           WHEN rule = '= 0'     THEN IFF(observed = 0, 'PASS', 'FAIL')
           WHEN rule = '<= 10'   THEN IFF(observed <= 10, 'PASS', 'FAIL')
           WHEN rule = '<= 0.08' THEN IFF(observed <= 0.08, 'PASS', 'FAIL')
         END,
         details
  FROM checks;

  SELECT COUNT(*) INTO :failed FROM ORDERS_STREAMING.OPS.DQ_RESULTS
  WHERE run_at = :run_ts AND status = 'FAIL';
  RETURN '7 checks run, ' || failed || ' failed';
END;
$$;

-- Latest result of each check
CREATE OR REPLACE VIEW DQ_LATEST AS
SELECT * FROM DQ_RESULTS
WHERE run_at = (SELECT MAX(run_at) FROM DQ_RESULTS);

-- Run once by hand and look
CALL RUN_DQ_CHECKS();
SELECT check_name, observed, rule, status, details FROM DQ_LATEST ORDER BY status, check_name;

-- Schedule it every 5 minutes. Tasks need EXECUTE TASK (granted once by ACCOUNTADMIN).
USE ROLE ACCOUNTADMIN;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;
USE ROLE SYSADMIN;
CREATE OR REPLACE TASK DQ_TASK
  WAREHOUSE = ORDERS_WH
  SCHEDULE = '5 MINUTE'
  COMMENT = 'Runs data quality checks for orders-streaming'
AS
  CALL ORDERS_STREAMING.OPS.RUN_DQ_CHECKS();
ALTER TASK DQ_TASK RESUME;
-- Stop it when you're done for the day:  ALTER TASK ORDERS_STREAMING.OPS.DQ_TASK SUSPEND;
