-- =====================================================================
-- orders-streaming: one-time Snowflake setup (personal/trial account)
-- Run in a Snowsight worksheet, top to bottom.
-- Step 6 needs the public key from: scripts/make_keys.sh
-- =====================================================================

-- 1) Warehouse + database + schemas (SYSADMIN owns them)
USE ROLE SYSADMIN;
CREATE WAREHOUSE IF NOT EXISTS ORDERS_WH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60            -- turns off after 60 s idle
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS ORDERS_STREAMING;
CREATE SCHEMA IF NOT EXISTS ORDERS_STREAMING.BRONZE;   -- raw events from Kafka
CREATE SCHEMA IF NOT EXISTS ORDERS_STREAMING.SILVER;   -- one row per order
CREATE SCHEMA IF NOT EXISTS ORDERS_STREAMING.GOLD;     -- facts, dims, semantic view

-- 2) Cost guard: stop the warehouse after 5 credits a month (trial safety)
USE ROLE ACCOUNTADMIN;
CREATE RESOURCE MONITOR IF NOT EXISTS ORDERS_RM
  WITH CREDIT_QUOTA = 5 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE ORDERS_WH SET RESOURCE_MONITOR = ORDERS_RM;

-- 3) Role for the Kafka connector
USE ROLE SECURITYADMIN;
CREATE ROLE IF NOT EXISTS KAFKA_CONNECTOR_ROLE;
GRANT ROLE KAFKA_CONNECTOR_ROLE TO ROLE SYSADMIN;      -- so SYSADMIN can see what it creates

-- 4) What the connector may do: only land data in BRONZE
USE ROLE SYSADMIN;
GRANT USAGE ON DATABASE ORDERS_STREAMING TO ROLE KAFKA_CONNECTOR_ROLE;
GRANT USAGE ON SCHEMA ORDERS_STREAMING.BRONZE TO ROLE KAFKA_CONNECTOR_ROLE;
GRANT CREATE TABLE, CREATE STAGE, CREATE PIPE ON SCHEMA ORDERS_STREAMING.BRONZE TO ROLE KAFKA_CONNECTOR_ROLE;

-- 5) Service user for the connector: no password, key pair only
USE ROLE USERADMIN;
CREATE USER IF NOT EXISTS KAFKA_CONNECTOR_USER
  TYPE = SERVICE
  DEFAULT_ROLE = KAFKA_CONNECTOR_ROLE
  COMMENT = 'orders-streaming Kafka connector (key pair only)';
USE ROLE SECURITYADMIN;
GRANT ROLE KAFKA_CONNECTOR_ROLE TO USER KAFKA_CONNECTOR_USER;

-- 6) Paste the public key printed by scripts/make_keys.sh (one line, no BEGIN/END lines)
USE ROLE SECURITYADMIN;
ALTER USER KAFKA_CONNECTOR_USER SET RSA_PUBLIC_KEY = 'PASTE_PUBLIC_KEY_HERE';

-- Check: RSA_PUBLIC_KEY_FP should now have a value
DESC USER KAFKA_CONNECTOR_USER;
