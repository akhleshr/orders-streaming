-- Large orders the Flink job flags with a business rule (amount >= 2,000). Run once on an existing database:
--   docker exec -i postgres psql -U orders -d fast_store < postgres/02_flagged_orders.sql
CREATE TABLE IF NOT EXISTS flagged_orders (
    order_id    TEXT          PRIMARY KEY,      -- upsert key: a replay or duplicate overwrites
    event_time  TIMESTAMPTZ   NOT NULL,
    region      TEXT          NOT NULL,
    product     TEXT          NOT NULL,
    quantity    INT           NOT NULL,
    amount      NUMERIC(12,2) NOT NULL,
    flag        TEXT          NOT NULL,         -- large_order
    method      TEXT          NOT NULL,         -- rule
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
