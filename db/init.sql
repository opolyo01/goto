-- Order Pipeline schema.
--
-- `orders` is the single source of truth for order state. `version` is used
-- for optimistic concurrency (compare-and-swap) so that a stage transition
-- can only ever be applied once, even if the same pipeline job gets
-- delivered more than once by the queue (at-least-once delivery).
--
-- `order_events` is an append-only audit trail: every attempted and
-- successful transition is recorded, which is what lets the dashboard show
-- a live activity feed and lets us prove, after the fact, that no order was
-- silently dropped or double-processed.

CREATE TABLE IF NOT EXISTS orders (
    id               UUID PRIMARY KEY,
    customer_id      TEXT NOT NULL,
    restaurant_id    TEXT NOT NULL,
    courier_id       TEXT,
    items            JSONB NOT NULL,
    total_cents      INTEGER NOT NULL,
    status           TEXT NOT NULL DEFAULT 'PLACED',
    version          INTEGER NOT NULL DEFAULT 0,
    attempt_count    INTEGER NOT NULL DEFAULT 0,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at);

CREATE TABLE IF NOT EXISTS order_events (
    id           BIGSERIAL PRIMARY KEY,
    order_id     UUID NOT NULL REFERENCES orders (id),
    from_status  TEXT,
    to_status    TEXT NOT NULL,
    detail       TEXT,
    worker_id    TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_order_events_order_id ON order_events (order_id);
CREATE INDEX IF NOT EXISTS idx_order_events_created_at ON order_events (created_at);

CREATE TABLE IF NOT EXISTS order_requests (
    idempotency_key TEXT PRIMARY KEY,
    request_hash    TEXT NOT NULL,
    order_id        UUID NOT NULL REFERENCES orders (id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox_messages (
    id               BIGSERIAL PRIMARY KEY,
    topic            TEXT NOT NULL,
    message_key      TEXT NOT NULL,
    payload          JSONB NOT NULL,
    publish_attempts INTEGER NOT NULL DEFAULT 0,
    published_at     TIMESTAMPTZ,
    last_attempt_at  TIMESTAMPTZ,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_outbox_messages_unpublished
    ON outbox_messages (published_at, id) WHERE published_at IS NULL;

-- AI interpretations are advisory artifacts, kept separately from the
-- source-of-truth order state. `order_version` makes the write idempotent for
-- one particular transition to FAILED while retaining diagnoses from later
-- manual retry cycles.
CREATE TABLE IF NOT EXISTS order_failure_diagnoses (
    id             BIGSERIAL PRIMARY KEY,
    order_id       UUID NOT NULL REFERENCES orders (id),
    order_version  INTEGER NOT NULL,
    model           TEXT NOT NULL,
    prompt_version  TEXT NOT NULL,
    diagnosis       JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, order_version)
);

CREATE INDEX IF NOT EXISTS idx_order_failure_diagnoses_order_id
    ON order_failure_diagnoses (order_id, created_at DESC);
