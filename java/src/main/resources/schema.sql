-- Agent Retry Lab — experiment schema (PostgreSQL).
-- Synthetic experiment only: a generic order workflow used to measure
-- agent-retry / duplicate-execution semantics. No real money moves, no
-- payment provider is involved. The evaluator reads these tables
-- directly after each run.
--
-- Duplicate definition: a duplicate business operation is count > 1 in
-- side_effects for a given (order_id, kind).
-- The ledger is a synthetic balance table; amounts are synthetic units.

CREATE TABLE IF NOT EXISTS orders (
    order_id   VARCHAR PRIMARY KEY,
    state      VARCHAR NOT NULL, -- DRAFT | RESERVED | CHARGED | CONFIRMED | CANCELLED
    version    INT NOT NULL,     -- optimistic version, incremented per successful step
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS side_effects (
    id         BIGSERIAL PRIMARY KEY,
    order_id   VARCHAR NOT NULL,
    kind       VARCHAR NOT NULL, -- reservation | charge | confirmation
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- The "stock table" for this lab is the reservation rows in
-- side_effects; there is no separate stock table.
CREATE INDEX IF NOT EXISTS idx_side_effects_order_kind
    ON side_effects (order_id, kind);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    "key"         VARCHAR PRIMARY KEY, -- one key per (order_id, step)
    order_id      VARCHAR NOT NULL,
    step          VARCHAR NOT NULL,    -- reserve | charge | confirm
    response_json TEXT NOT NULL,       -- stored response, replayed verbatim on a duplicate key
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    order_id     VARCHAR NOT NULL,
    event_type   VARCHAR NOT NULL, -- order.created | order.reserved | order.charged | order.confirmed
    payload      TEXT NOT NULL,
    published_at TIMESTAMP NULL   -- NULL until the relay publishes the row to Kafka
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox (published_at);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     VARCHAR PRIMARY KEY,
    order_id     VARCHAR NOT NULL,
    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS workflow_state (
    order_id        VARCHAR PRIMARY KEY,
    current_step    VARCHAR NOT NULL, -- last step checkpointed
    completed_steps TEXT NOT NULL DEFAULT '', -- comma-separated steps, e.g. 'create,reserve'
    pending_step    VARCHAR NULL,     -- next step to run, NULL when the workflow is complete
    updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS approvals (
    order_id   VARCHAR NOT NULL,
    step       VARCHAR NOT NULL, -- charge (the only gated step)
    status     VARCHAR NOT NULL, -- PENDING | APPROVED
    decided_at TIMESTAMP NULL,
    delay_ms   INT NOT NULL      -- recorded delay of the scripted stand-in approver
);

CREATE TABLE IF NOT EXISTS reconciliation_runs (
    id               BIGSERIAL PRIMARY KEY,
    started_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    mismatches_found INT NOT NULL,
    actions_taken    TEXT NOT NULL -- '; '-joined actions, or 'none'
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id         BIGSERIAL PRIMARY KEY,
    order_id   VARCHAR NOT NULL,
    kind       VARCHAR NOT NULL, -- charge | reversal (compensating entry, stronger only)
    amount     INT NOT NULL,     -- synthetic units; no real money
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
