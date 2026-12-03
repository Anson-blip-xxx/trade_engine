-- Auxiliary SANDBOX traversal only. Never admission, signal or market freshness.
-- One mutable row, no per-round immutable history and no local business file.
CREATE TABLE IF NOT EXISTS v2_market_certifier_progress (
    environment text PRIMARY KEY CHECK (environment = 'SANDBOX'),
    after_symbol text NOT NULL DEFAULT '' CHECK (length(after_symbol) <= 64),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO v2_market_certifier_progress (environment) VALUES ('SANDBOX')
ON CONFLICT (environment) DO NOTHING;
REVOKE ALL ON v2_market_certifier_progress FROM PUBLIC;
