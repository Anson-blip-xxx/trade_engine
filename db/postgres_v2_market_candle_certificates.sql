-- Additive, independently deployable proof table. The original seven-column
-- v2_market_symbol_heads layout stays compatible with older publishers.
CREATE TABLE IF NOT EXISTS v2_market_candle_certificates (
    environment text NOT NULL CHECK (environment IN ('SANDBOX','LIVE')),
    symbol text NOT NULL,
    observed_at_ms bigint NOT NULL CHECK (
        observed_at_ms >= 86400000 AND observed_at_ms <= 9007199254740991
        AND observed_at_ms % 60000 = 0
    ),
    frame_id text NOT NULL CHECK (length(frame_id) BETWEEN 1 AND 256),
    cache_digest text NOT NULL CHECK (cache_digest ~ '^[0-9a-f]{64}$'),
    cache_schema text NOT NULL CHECK (cache_schema = 'archived-candles-v1'),
    PRIMARY KEY (environment,symbol),
    FOREIGN KEY (environment,symbol)
        REFERENCES v2_market_symbol_heads(environment,symbol) ON DELETE CASCADE
);

-- A certificate may survive a later RETRY head as proof of immutable older
-- archive facts; fresh publication must match the CURRENT head atomically.
CREATE OR REPLACE FUNCTION v2_market_candle_certificate_guard()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (
        (NEW.environment,NEW.symbol) IS DISTINCT FROM (OLD.environment,OLD.symbol)
        OR NEW.observed_at_ms < OLD.observed_at_ms
        OR (NEW.observed_at_ms = OLD.observed_at_ms AND
            (NEW.frame_id,NEW.cache_digest,NEW.cache_schema) IS DISTINCT FROM
            (OLD.frame_id,OLD.cache_digest,OLD.cache_schema))
    ) THEN
        RAISE EXCEPTION 'CANDLE_CERTIFICATE_REGRESSION_OR_CONFLICT'
            USING ERRCODE = '23514';
    END IF;
    PERFORM 1 FROM v2_market_symbol_heads h
      WHERE h.environment=NEW.environment AND h.symbol=NEW.symbol
        AND h.observed_at_ms=NEW.observed_at_ms AND h.frame_id=NEW.frame_id
        AND h.status='CURRENT'
      FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'CANDLE_CERTIFICATE_CURRENT_HEAD_REQUIRED'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS v2_market_candle_certificate_guard
    ON v2_market_candle_certificates;
CREATE TRIGGER v2_market_candle_certificate_guard
    BEFORE INSERT OR UPDATE ON v2_market_candle_certificates
    FOR EACH ROW EXECUTE FUNCTION v2_market_candle_certificate_guard();
