-- =====================================================================
-- Semantic view on GOLD: what each metric means, for the insight agent (A2) later.
-- Note: a metric's name must differ from the table's column names, or Snowflake sees a cycle
-- (e.g. metric gross_revenue -> fact -> column gross_revenue -> the metric again).
-- So every fact, dimension and metric here has a name that is not a column name.
-- =====================================================================
USE ROLE SYSADMIN;
USE SCHEMA ORDERS_STREAMING.GOLD;

CREATE OR REPLACE SEMANTIC VIEW ORDERS_SV
  TABLES (
    daily    AS ORDERS_STREAMING.GOLD.FCT_ORDERS_DAILY PRIMARY KEY (order_date, region, product)
             COMMENT = 'Orders per day, region and product (UTC days)',
    regions  AS ORDERS_STREAMING.GOLD.DIM_REGION  PRIMARY KEY (region),
    products AS ORDERS_STREAMING.GOLD.DIM_PRODUCT PRIMARY KEY (product)
  )
  RELATIONSHIPS (
    daily_to_region  AS daily (region)  REFERENCES regions,
    daily_to_product AS daily (product) REFERENCES products
  )
  FACTS (
    daily.orders_count     AS orders,
    daily.cancelled_count  AS cancelled_orders,
    daily.gross_amount     AS gross_revenue,
    daily.net_amount       AS net_revenue
  )
  DIMENSIONS (
    daily.order_day        AS order_date WITH SYNONYMS = ('day', 'date', 'order date') COMMENT = 'Day the order was placed (UTC)',
    regions.region_name    AS region     WITH SYNONYMS = ('region', 'area', 'market'),
    products.product_name  AS product    WITH SYNONYMS = ('product', 'item', 'sku'),
    products.product_category AS category WITH SYNONYMS = ('category')
  )
  METRICS (
    daily.total_orders     AS SUM(daily.orders_count)    WITH SYNONYMS = ('number of orders', 'order count'),
    daily.total_cancellations AS SUM(daily.cancelled_count) WITH SYNONYMS = ('cancellations', 'cancels'),
    daily.total_gross_revenue AS SUM(daily.gross_amount)    COMMENT = 'All placed orders, before cancels',
    daily.total_net_revenue AS SUM(daily.net_amount)      WITH SYNONYMS = ('revenue', 'sales')
                           COMMENT = 'Revenue after removing cancelled orders. Default meaning of revenue.',
    daily.cancel_rate      AS DIV0(SUM(daily.cancelled_count), SUM(daily.orders_count))
                           WITH SYNONYMS = ('cancellation rate') COMMENT = 'Share of orders cancelled, 0 to 1'
  )
  COMMENT = 'Orders streaming: daily orders, revenue and cancels by region and product';

-- Check: query it without any AI
SELECT * FROM SEMANTIC_VIEW(
  ORDERS_SV
  DIMENSIONS regions.region_name
  METRICS daily.total_orders, daily.total_net_revenue, daily.cancel_rate
) ORDER BY total_net_revenue DESC;
