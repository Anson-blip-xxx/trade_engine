-- Additive scheduling hints; no signal/task/decision history is rewritten.
ALTER TABLE v2_strategy_claim_cursors
    ADD COLUMN discovery_expiry_ms BIGINT,
    ADD COLUMN discovery_signal_id UUID,
    ADD CONSTRAINT v2_strategy_discovery_cursor_pair CHECK (
        (discovery_expiry_ms IS NULL) = (discovery_signal_id IS NULL)),
    ADD CONSTRAINT v2_strategy_discovery_cursor_nonnegative CHECK (
        discovery_expiry_ms IS NULL OR discovery_expiry_ms >= 0);
