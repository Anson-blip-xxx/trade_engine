-- Disposable bounded scheduling hints, not receipts, leases or trading state.
CREATE TABLE IF NOT EXISTS v2_strategy_claim_cursors (
    consumer TEXT NOT NULL,
    source TEXT NOT NULL,
    environment TEXT NOT NULL,
    live_expiry_ms BIGINT,
    live_signal_id UUID,
    ready_signal_id UUID,
    prefer_history BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer,source,environment),
    CHECK ((live_expiry_ms IS NULL) = (live_signal_id IS NULL)),
    CHECK (live_expiry_ms IS NULL OR live_expiry_ms >= 0)
);
