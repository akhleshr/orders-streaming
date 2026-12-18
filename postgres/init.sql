-- Fast store for the live dashboard. Runs once, when the Postgres container is first created.
CREATE TABLE IF NOT EXISTS orders_per_minute (
    window_start  TIMESTAMPTZ   NOT NULL,   -- start of the 1-minute window
    region        TEXT          NOT NULL,
    orders        INT           NOT NULL,
    revenue       NUMERIC(12,2) NOT NULL,
    cancels       INT           NOT NULL,
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, region)      -- upsert key: a replay overwrites, never doubles
);

-- How Flink will write (upsert). Shown here so you can test it by hand:
-- INSERT INTO orders_per_minute (window_start, region, orders, revenue, cancels)
-- VALUES ('2026-12-17 14:01:00+00', 'West', 12, 540.00, 1)
-- ON CONFLICT (window_start, region) DO UPDATE
--   SET orders = EXCLUDED.orders, revenue = EXCLUDED.revenue,
--       cancels = EXCLUDED.cancels, updated_at = now();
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
