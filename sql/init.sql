CREATE TABLE IF NOT EXISTS purchase_events (
    event_id      text PRIMARY KEY,
    customer_id   text NOT NULL,
    event_time    timestamptz NOT NULL,
    amount_cents  bigint NOT NULL CHECK (amount_cents > 0),
    currency      text NOT NULL CHECK (currency ~ '^[A-Z]{3}$')
);
CREATE INDEX IF NOT EXISTS purchase_events_customer_time
    ON purchase_events (customer_id, event_time DESC);
