-- Independent V2 schema; isolated QA only until cutover.
CREATE TABLE v2_decision_evidence (
    evidence_ref TEXT PRIMARY KEY,
    config_digest TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    config JSONB NOT NULL CHECK (jsonb_typeof(config) = 'object'),
    snapshot JSONB NOT NULL CHECK (jsonb_typeof(snapshot) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (evidence_ref, config_digest, strategy_version)
);
CREATE FUNCTION v2_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable business record';
END;
$$;
CREATE TRIGGER v2_evidence_immutable BEFORE UPDATE OR DELETE ON v2_decision_evidence
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

CREATE TABLE v2_trade_intents (
    intent_id UUID PRIMARY KEY,
    exchange TEXT NOT NULL,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    product TEXT NOT NULL,
    producer TEXT NOT NULL,
    request_key TEXT NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    payload_digest TEXT NOT NULL CHECK (payload_digest ~ '^[0-9a-f]{64}$'),
    evidence_ref TEXT NOT NULL,
    config_digest TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RECEIVED' CHECK (status IN (
        'RECEIVED','REJECTED','EXPIRED','EXECUTING','UNKNOWN',
        'CANCELLED','PARTIALLY_FILLED','FILLED')),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    data_revision BIGINT NOT NULL DEFAULT 1 CHECK (data_revision > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (exchange, account_id, environment, product, producer, request_key),
    FOREIGN KEY (evidence_ref, config_digest, strategy_version)
        REFERENCES v2_decision_evidence (evidence_ref, config_digest, strategy_version)
);

CREATE TABLE v2_domain_outbox (
    event_id UUID PRIMARY KEY,
    intent_id UUID NOT NULL REFERENCES v2_trade_intents(intent_id),
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (intent_id, event_type)
);
CREATE FUNCTION v2_guard_intent_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['status','version','data_revision']) IS DISTINCT FROM
       (to_jsonb(OLD) - ARRAY['status','version','data_revision']) THEN
        RAISE EXCEPTION 'immutable intent identity';
    END IF;
    IF NEW.version < OLD.version OR NEW.data_revision < OLD.data_revision THEN
        RAISE EXCEPTION 'intent version cannot move backwards';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_intent_identity BEFORE UPDATE ON v2_trade_intents
FOR EACH ROW EXECUTE FUNCTION v2_guard_intent_identity();
CREATE TRIGGER v2_intent_no_delete BEFORE DELETE ON v2_trade_intents
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
-- Submission requires a committed order-state CAS, never an outbox event alone.

CREATE TABLE v2_episodes (
    episode_id UUID PRIMARY KEY REFERENCES v2_trade_intents(intent_id),
    slot_key TEXT NOT NULL,
    accounting_revision BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','SETTLED','ABORTED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX v2_one_active_episode ON v2_episodes(slot_key) WHERE status='ACTIVE';

CREATE TABLE v2_orders (
    order_id UUID PRIMARY KEY,
    episode_id UUID NOT NULL REFERENCES v2_episodes(episode_id),
    leg TEXT NOT NULL CHECK (leg IN ('OPEN','CLOSE')),
    client_order_id TEXT NOT NULL UNIQUE,
    request_key TEXT NOT NULL,
    quantity NUMERIC(38,18) NOT NULL CHECK (quantity > 0),
    order_type TEXT NOT NULL DEFAULT 'MARKET' CHECK (order_type IN ('MARKET','LIMIT')),
    limit_price NUMERIC(38,18),
    time_in_force TEXT,
    request_evidence JSONB NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(request_evidence)='object'),
    status TEXT NOT NULL DEFAULT 'PREPARED' CHECK (status IN (
        'PREPARED','SUBMITTING','UNKNOWN','ACKNOWLEDGED','FILLED','CANCELLED','REJECTED','RECONCILED')),
    CHECK (status <> 'RECONCILED' OR leg='CLOSE'),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    exchange_order_id TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (episode_id, leg, request_key),
    CHECK ((order_type='MARKET' AND limit_price IS NULL AND time_in_force IS NULL)
        OR (order_type='LIMIT' AND limit_price IS NOT NULL AND limit_price>0
            AND time_in_force IS NOT NULL AND time_in_force IN ('GTC','IOC','FOK')))
);
CREATE FUNCTION v2_guard_order_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['status','version','exchange_order_id','updated_at']) IS DISTINCT FROM
       (to_jsonb(OLD) - ARRAY['status','version','exchange_order_id','updated_at']) THEN
        RAISE EXCEPTION 'immutable order identity';
    END IF;
    IF OLD.exchange_order_id IS NOT NULL AND NEW.exchange_order_id IS DISTINCT FROM OLD.exchange_order_id THEN
        RAISE EXCEPTION 'immutable exchange order identity';
    END IF;
    IF NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'order update requires next version';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_order_identity BEFORE UPDATE ON v2_orders
FOR EACH ROW EXECUTE FUNCTION v2_guard_order_identity();
CREATE TRIGGER v2_order_no_delete BEFORE DELETE ON v2_orders
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_order_events (
    event_id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES v2_orders(order_id),
    version BIGINT NOT NULL,
    status TEXT NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (order_id,version)
);
CREATE TRIGGER v2_order_events_immutable BEFORE UPDATE OR DELETE ON v2_order_events
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

CREATE TABLE v2_order_recovery (
    order_id UUID PRIMARY KEY REFERENCES v2_orders(order_id),
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    error_code TEXT
);
CREATE INDEX v2_recovery_due ON v2_order_recovery(next_attempt_at);

CREATE TABLE v2_fills (
    fill_key TEXT PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES v2_orders(order_id),
    quantity NUMERIC(38,18) NOT NULL CHECK (quantity > 0),
    price NUMERIC(38,18) NOT NULL CHECK (price > 0),
    fee NUMERIC(38,18) NOT NULL,
    fee_currency TEXT NOT NULL,
    occurred_at_ms BIGINT NOT NULL CHECK (occurred_at_ms >= 0),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER v2_fills_immutable BEFORE UPDATE OR DELETE ON v2_fills
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE INDEX v2_fills_order ON v2_fills(order_id);
CREATE TABLE v2_fill_observations (
    fill_key TEXT NOT NULL REFERENCES v2_fills(fill_key),
    evidence_digest TEXT NOT NULL CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object'),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (fill_key,evidence_digest)
);
CREATE TRIGGER v2_fill_observations_immutable BEFORE UPDATE OR DELETE ON v2_fill_observations
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_cash_adjustments (
    adjustment_key TEXT PRIMARY KEY,
    episode_id UUID NOT NULL REFERENCES v2_episodes(episode_id),
    amount NUMERIC(38,18) NOT NULL,
    currency TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('FUNDING','CORRECTION')),
    occurred_at_ms BIGINT NOT NULL CHECK (occurred_at_ms >= 0),
    evidence JSONB NOT NULL
);
CREATE TRIGGER v2_cash_immutable BEFORE UPDATE OR DELETE ON v2_cash_adjustments
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE INDEX v2_cash_episode ON v2_cash_adjustments(episode_id);

-- Unallocated external income must survive process restarts independently of PnL.
CREATE TABLE v2_income_imports (
    run_id UUID PRIMARY KEY,
    scope JSONB NOT NULL CHECK (jsonb_typeof(scope)='object'),
    start_ms BIGINT NOT NULL CHECK (start_ms>=0), end_ms BIGINT NOT NULL CHECK (end_ms>=start_ms),
    status TEXT NOT NULL CHECK (status IN ('RUNNING','FETCHED','PARTIAL','FAILED')),
    pages BIGINT NOT NULL DEFAULT 0 CHECK (pages>=0), row_count BIGINT NOT NULL DEFAULT 0 CHECK (row_count>=0),
    error_code TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION v2_guard_income_import() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status <> 'RUNNING' OR
       (NEW.run_id,NEW.scope,NEW.start_ms,NEW.end_ms,NEW.started_at) IS DISTINCT FROM
       (OLD.run_id,OLD.scope,OLD.start_ms,OLD.end_ms,OLD.started_at) OR
       NEW.pages < OLD.pages OR NEW.row_count < OLD.row_count THEN
        RAISE EXCEPTION 'immutable import identity or terminal result';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_income_import_guard BEFORE UPDATE ON v2_income_imports
FOR EACH ROW EXECUTE FUNCTION v2_guard_income_import();
CREATE TRIGGER v2_income_import_no_delete BEFORE DELETE ON v2_income_imports
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_exchange_income (
    income_id UUID PRIMARY KEY,
    exchange TEXT NOT NULL, account_id TEXT NOT NULL, environment TEXT NOT NULL, product TEXT NOT NULL,
    income_type TEXT NOT NULL, source_id TEXT NOT NULL, symbol TEXT NOT NULL,
    amount NUMERIC(38,18) NOT NULL, currency TEXT NOT NULL,
    occurred_at_ms BIGINT NOT NULL CHECK (occurred_at_ms >= 0),
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object'),
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(exchange,account_id,environment,product,income_type,source_id)
);
CREATE TRIGGER v2_income_immutable BEFORE UPDATE OR DELETE ON v2_exchange_income
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE INDEX v2_income_scope_time ON v2_exchange_income(exchange,account_id,environment,product,occurred_at_ms);
CREATE TABLE v2_income_allocations (
    income_id UUID PRIMARY KEY REFERENCES v2_exchange_income(income_id),
    episode_id UUID NOT NULL REFERENCES v2_episodes(episode_id),
    adjustment_key TEXT NOT NULL UNIQUE REFERENCES v2_cash_adjustments(adjustment_key),
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object')
);
CREATE TRIGGER v2_income_allocation_immutable BEFORE UPDATE OR DELETE ON v2_income_allocations
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE FUNCTION v2_guard_income_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM v2_exchange_income i JOIN v2_cash_adjustments c ON c.adjustment_key=NEW.adjustment_key
        JOIN v2_trade_intents t ON t.intent_id=c.episode_id
        WHERE i.income_id=NEW.income_id AND c.episode_id=NEW.episode_id AND i.income_type='FUNDING_FEE'
        AND c.kind='FUNDING' AND c.amount=i.amount AND c.currency=i.currency AND c.occurred_at_ms=i.occurred_at_ms
        AND (i.exchange,i.account_id,i.environment,i.product,i.symbol)=
            (t.exchange,t.account_id,t.environment,t.product,t.payload->>'symbol')
    ) THEN
        RAISE EXCEPTION 'income allocation must match original financial fact and owner';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_income_allocation_owner BEFORE INSERT ON v2_income_allocations
FOR EACH ROW EXECUTE FUNCTION v2_guard_income_allocation();

-- Historical valuation, not an assertion of a currency exchange transaction.
CREATE TABLE v2_fx_valuations (
    episode_id UUID NOT NULL REFERENCES v2_episodes(episode_id),
    request_key TEXT NOT NULL,
    fill_key TEXT REFERENCES v2_fills(fill_key),
    adjustment_key TEXT REFERENCES v2_cash_adjustments(adjustment_key),
    fact_key TEXT GENERATED ALWAYS AS (COALESCE(fill_key,adjustment_key)) STORED,
    fact_kind TEXT GENERATED ALWAYS AS (CASE WHEN fill_key IS NULL THEN 'CASH' ELSE 'FEE' END) STORED,
    source_currency TEXT NOT NULL,
    target_currency TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    rate NUMERIC(38,18) NOT NULL CHECK (rate > 0),
    quote_at_ms BIGINT NOT NULL CHECK (quote_at_ms >= 0),
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object'),
    CHECK ((fill_key IS NULL) <> (adjustment_key IS NULL)),
    CHECK (source_currency <> target_currency),
    PRIMARY KEY (episode_id,request_key),
    UNIQUE (fact_kind,fact_key,target_currency,version)
);
CREATE TRIGGER v2_fx_immutable BEFORE UPDATE OR DELETE ON v2_fx_valuations
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE FUNCTION v2_guard_valuation_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_id UUID; original_currency TEXT;
BEGIN
    IF NEW.fill_key IS NOT NULL THEN
        SELECT o.episode_id,f.fee_currency INTO owner_id,original_currency
        FROM v2_fills f JOIN v2_orders o USING(order_id) WHERE f.fill_key=NEW.fill_key;
    ELSE
        SELECT episode_id,currency INTO owner_id,original_currency
        FROM v2_cash_adjustments WHERE adjustment_key=NEW.adjustment_key;
    END IF;
    IF owner_id IS DISTINCT FROM NEW.episode_id OR original_currency IS DISTINCT FROM NEW.source_currency THEN
        RAISE EXCEPTION 'valuation must belong to original fact owner and currency';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_fx_owner BEFORE INSERT ON v2_fx_valuations
FOR EACH ROW EXECUTE FUNCTION v2_guard_valuation_owner();

CREATE TABLE v2_consumer_receipts (
    consumer TEXT NOT NULL,
    event_id UUID NOT NULL REFERENCES v2_domain_outbox(event_id),
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer,event_id)
);
CREATE TABLE v2_delivery_attempts (
    consumer TEXT NOT NULL,
    event_id UUID NOT NULL REFERENCES v2_domain_outbox(event_id),
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_until TIMESTAMPTZ,
    lease_token UUID,
    error_code TEXT,
    PRIMARY KEY (consumer,event_id)
);
CREATE INDEX v2_delivery_due ON v2_delivery_attempts(consumer,next_attempt_at);
CREATE TRIGGER v2_outbox_immutable BEFORE UPDATE OR DELETE ON v2_domain_outbox
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

CREATE TABLE v2_settlements (
    episode_id UUID NOT NULL REFERENCES v2_episodes(episode_id),
    revision BIGINT NOT NULL,
    currency TEXT NOT NULL,
    evidence JSONB NOT NULL,
    settled_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (episode_id, revision)
);
CREATE TRIGGER v2_settlement_immutable BEFORE UPDATE OR DELETE ON v2_settlements
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Derived strategy analysis remains immutable and traceable to settlement facts.
CREATE TABLE v2_directional_outcomes (
    episode_id UUID PRIMARY KEY REFERENCES v2_episodes(episode_id),
    exchange TEXT NOT NULL, account_id TEXT NOT NULL, environment TEXT NOT NULL, product TEXT NOT NULL,
    producer TEXT NOT NULL CHECK (producer IN ('s6','s8')),
    symbol TEXT NOT NULL, event_type TEXT NOT NULL,
    closed_at_ms BIGINT NOT NULL CHECK (closed_at_ms >= 0),
    settlement_revision BIGINT NOT NULL CHECK (settlement_revision >= 0),
    net_pnl NUMERIC(38,18) NOT NULL, return_pct NUMERIC(38,18) NOT NULL,
    quality_score NUMERIC(38,18) NOT NULL CHECK (quality_score BETWEEN 0 AND 100),
    closing_price NUMERIC(38,18) NOT NULL CHECK (closing_price > 0),
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object'),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX v2_directional_outcomes_rollup ON v2_directional_outcomes(
    exchange,account_id,environment,product,producer,symbol,event_type,closed_at_ms
);
CREATE TRIGGER v2_directional_outcomes_immutable BEFORE UPDATE OR DELETE ON v2_directional_outcomes
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

CREATE TABLE v2_directional_followups (
    episode_id UUID NOT NULL REFERENCES v2_directional_outcomes(episode_id),
    horizon_minutes BIGINT NOT NULL CHECK (horizon_minutes=60),
    observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms >= 0),
    price NUMERIC(38,18) NOT NULL CHECK (price > 0),
    post_close_return_pct NUMERIC(38,18) NOT NULL,
    evidence JSONB NOT NULL CHECK (jsonb_typeof(evidence)='object'),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (episode_id,horizon_minutes)
);
CREATE TRIGGER v2_directional_followups_immutable BEFORE UPDATE OR DELETE ON v2_directional_followups
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Non-ledger strategy state. Every write is versioned, audited and idempotent.
-- Financial mutations spanning these rows and orders require one transaction.
-- Full coverage facts are content-addressed instead of copied every poll.
CREATE TABLE v2_coverage_blobs (
    blob_id TEXT PRIMARY KEY CHECK (blob_id ~ '^[0-9a-f]{64}$'),
    content_json TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (blob_id=encode(sha256(convert_to(content_json,'UTF8')),'hex')),
    CHECK (jsonb_typeof(content_json::jsonb)='object'),
    CHECK (content_json::jsonb->>'kind' IN ('EPISODE','ORDER','PROTECTION','CHUNK','MANIFEST')),
    CHECK (jsonb_typeof(content_json::jsonb->'account_scope')='object')
);
CREATE TRIGGER v2_coverage_blobs_immutable BEFORE UPDATE OR DELETE ON v2_coverage_blobs
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

CREATE TABLE v2_business_state (
    state_id UUID PRIMARY KEY,
    scope JSONB NOT NULL CHECK (jsonb_typeof(scope)='object'),
    version BIGINT NOT NULL CHECK (version >= 0),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload)='object'),
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);
-- Keep safety scans independent of unrelated historical state volume.
CREATE INDEX v2_protection_active_states ON v2_business_state(state_id)
WHERE NOT deleted AND scope->>'namespace'='testnet-protection-v1';
CREATE INDEX v2_protection_recovery_keys ON v2_business_state((scope->>'key'))
WHERE NOT deleted AND scope->>'namespace'='protection-recovery-result-v1';
CREATE TABLE v2_state_history (
    event_id UUID PRIMARY KEY,
    state_id UUID NOT NULL REFERENCES v2_business_state(state_id),
    request_key TEXT NOT NULL,
    expected_version BIGINT NOT NULL,
    version BIGINT NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload)='object'),
    deleted BOOLEAN NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (state_id,version),
    UNIQUE (state_id,request_key)
);
CREATE TRIGGER v2_state_history_immutable BEFORE UPDATE OR DELETE ON v2_state_history
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
ALTER TABLE v2_business_state ADD CONSTRAINT v2_state_current_has_history
FOREIGN KEY (state_id,version) REFERENCES v2_state_history(state_id,version)
DEFERRABLE INITIALLY DEFERRED;
CREATE FUNCTION v2_guard_state_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state_id IS DISTINCT FROM OLD.state_id OR NEW.scope IS DISTINCT FROM OLD.scope THEN
        RAISE EXCEPTION 'immutable business state identity';
    END IF;
    IF NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'business state requires next version';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER v2_state_version BEFORE UPDATE ON v2_business_state
FOR EACH ROW EXECUTE FUNCTION v2_guard_state_version();
CREATE TRIGGER v2_state_no_delete BEFORE DELETE ON v2_business_state
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Hot discovery's expiry index is defined immediately after this table.
CREATE TABLE v2_inbound_signals (
    signal_id UUID PRIMARY KEY,
    source TEXT NOT NULL,
    environment TEXT NOT NULL,
    request_key TEXT NOT NULL,
    snapshot JSONB NOT NULL CHECK (jsonb_typeof(snapshot)='object'),
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (source,environment,request_key)
);
CREATE INDEX v2_signals_live_discovery
ON v2_inbound_signals(source,environment,((snapshot->>'expires_at_ms')::bigint))
INCLUDE(signal_id);
CREATE INDEX v2_market_signal_demand
ON v2_inbound_signals(environment,source,received_at DESC);
CREATE TRIGGER v2_signals_immutable BEFORE UPDATE OR DELETE ON v2_inbound_signals
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_signal_receipts (
    consumer TEXT NOT NULL,
    signal_id UUID NOT NULL REFERENCES v2_inbound_signals(signal_id),
    outcome TEXT NOT NULL CHECK (outcome IN ('INTENT','IGNORED','EXPIRED')),
    intent_id UUID REFERENCES v2_trade_intents(intent_id),
    reason TEXT NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer,signal_id),
    CHECK ((outcome='INTENT' AND intent_id IS NOT NULL) OR
           (outcome<>'INTENT' AND intent_id IS NULL))
) WITH (
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 10000
);
ALTER TABLE v2_signal_receipts ALTER COLUMN consumer SET STATISTICS 1000;
CREATE TRIGGER v2_signal_receipts_immutable BEFORE UPDATE OR DELETE ON v2_signal_receipts
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
ALTER TABLE v2_decision_evidence ADD COLUMN signal_id UUID
GENERATED ALWAYS AS ((snapshot->>'signal_id')::uuid) STORED
REFERENCES v2_inbound_signals(signal_id);
ALTER TABLE v2_trade_intents ADD COLUMN signal_id UUID REFERENCES v2_inbound_signals(signal_id);
CREATE UNIQUE INDEX v2_one_intent_per_signal_consumer ON v2_trade_intents
(exchange,account_id,environment,product,producer,signal_id) WHERE signal_id IS NOT NULL;

ALTER TABLE v2_decision_evidence ADD UNIQUE (evidence_ref,signal_id);
CREATE TABLE v2_strategy_decisions (
    decision_id UUID PRIMARY KEY,
    consumer TEXT NOT NULL,
    signal_id UUID NOT NULL REFERENCES v2_inbound_signals(signal_id),
    evidence_ref TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('OPEN','IGNORED','EXPIRED')),
    side TEXT,
    quantity NUMERIC(38,18),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (evidence_ref,signal_id) REFERENCES v2_decision_evidence(evidence_ref,signal_id),
    UNIQUE (consumer,signal_id),
    CHECK ((action='OPEN' AND side IS NOT NULL AND side IN ('BUY','SELL') AND quantity IS NOT NULL AND quantity>0)
        OR (action<>'OPEN' AND side IS NULL AND quantity IS NULL))
);
CREATE TRIGGER v2_strategy_decisions_immutable BEFORE UPDATE OR DELETE ON v2_strategy_decisions
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Scheduling is not a signal receipt: INTENT can still be waiting for capacity.
CREATE TABLE v2_strategy_tasks (
    consumer TEXT NOT NULL,
    signal_id UUID NOT NULL REFERENCES v2_inbound_signals(signal_id),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    error_code TEXT,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (consumer,signal_id),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
) WITH (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 100000
);
CREATE INDEX v2_strategy_tasks_due ON v2_strategy_tasks(consumer,next_attempt_at,signal_id)
WHERE completed_at IS NULL;
-- Current never-attempted / requested-market task sets. These copied metadata
-- fields are only candidate hints; canonical signal/task checks remain required.
ALTER TABLE v2_strategy_tasks
    ADD COLUMN IF NOT EXISTS queue_source TEXT,
    ADD COLUMN IF NOT EXISTS queue_environment TEXT,
    ADD COLUMN IF NOT EXISTS queue_expiry_ms BIGINT;

DO $live_task_hints$
DECLARE ns text := current_schema();
BEGIN
EXECUTE format($ddl$
CREATE OR REPLACE FUNCTION %1$I.v2_strategy_live_hint_sync_row() RETURNS trigger
LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog,%1$I,pg_temp AS $fn$
BEGIN
    IF TG_OP='INSERT' OR NEW.queue_source IS NULL OR NEW.queue_environment IS NULL
       OR NEW.queue_expiry_ms IS NULL
       OR (NEW.signal_id,NEW.queue_source,NEW.queue_environment,NEW.queue_expiry_ms)
          IS DISTINCT FROM
          (OLD.signal_id,OLD.queue_source,OLD.queue_environment,OLD.queue_expiry_ms) THEN
        -- Immutable source facts, not caller hints. Malformed/oversized expiry
        -- gets no fast-lane hint; this advisory trigger adds no new admission
        -- authority or restriction to historical/non-normalized signal rows.
        SELECT s.source,s.environment,
            CASE WHEN s.snapshot->>'expires_at_ms' ~ '^[0-9]{1,18}$'
                 THEN (s.snapshot->>'expires_at_ms')::bigint ELSE NULL END
        INTO NEW.queue_source,NEW.queue_environment,NEW.queue_expiry_ms
        FROM v2_inbound_signals s WHERE s.signal_id=NEW.signal_id;
    END IF;
    RETURN NEW;
END;
$fn$;
$ddl$,ns);
IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='v2_strategy_tasks'::regclass
               AND tgname='v2_strategy_live_hint_sync' AND NOT tgisinternal) THEN
    EXECUTE 'CREATE TRIGGER v2_strategy_live_hint_sync BEFORE INSERT OR UPDATE
             ON v2_strategy_tasks FOR EACH ROW EXECUTE FUNCTION v2_strategy_live_hint_sync_row()';
END IF;
EXECUTE 'ALTER TABLE v2_strategy_tasks ENABLE ALWAYS TRIGGER v2_strategy_live_hint_sync';
END;
$live_task_hints$;
CREATE INDEX IF NOT EXISTS v2_strategy_tasks_live_first
ON v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,signal_id)
WHERE completed_at IS NULL AND attempts=0 AND queue_expiry_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS v2_strategy_tasks_live_market_retry
ON v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id)
WHERE completed_at IS NULL AND attempts>0 AND queue_expiry_ms IS NOT NULL
AND error_code IN ('CANDLE_ARCHIVE_STALE','CANDLE_HISTORY_INCOMPLETE');
-- Additive ready projection. Keep canonical task history, decisions, receipts
-- and leases intact. Apply this DDL in a short-lock transaction, then backfill
-- in separate bounded transactions; enable only after exact set validation.
CREATE TABLE IF NOT EXISTS v2_strategy_ready (
    consumer TEXT NOT NULL,
    signal_id UUID NOT NULL,
    PRIMARY KEY (consumer, signal_id),
    FOREIGN KEY (consumer, signal_id)
        REFERENCES v2_strategy_tasks(consumer, signal_id)
        ON UPDATE CASCADE ON DELETE CASCADE
) WITH (autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000);
CREATE TABLE IF NOT EXISTS v2_strategy_ready_control (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    enabled BOOLEAN NOT NULL DEFAULT false,
    validated_at TIMESTAMPTZ
);
-- Bounded typed claim hints, never task authority or signal completion.
CREATE TABLE IF NOT EXISTS v2_strategy_claim_cursors (
    consumer TEXT NOT NULL,
    source TEXT NOT NULL,
    environment TEXT NOT NULL,
    live_expiry_ms BIGINT,
    live_signal_id UUID,
    discovery_expiry_ms BIGINT,
    discovery_signal_id UUID,
    ready_signal_id UUID,
    prefer_history BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer,source,environment),
    CHECK ((live_expiry_ms IS NULL) = (live_signal_id IS NULL)),
    CHECK (live_expiry_ms IS NULL OR live_expiry_ms >= 0),
    CHECK ((discovery_expiry_ms IS NULL) = (discovery_signal_id IS NULL)),
    CHECK (discovery_expiry_ms IS NULL OR discovery_expiry_ms >= 0)
);
-- Every migration run invalidates prior proof before restoring the trigger.
-- Otherwise a disabled trigger could have missed tasks while enabled stayed true.
INSERT INTO v2_strategy_ready_control(singleton) VALUES (true)
ON CONFLICT(singleton) DO UPDATE SET enabled=false,validated_at=NULL;

DO $migration$
DECLARE ns text := current_schema();
BEGIN
EXECUTE format($ddl$
CREATE OR REPLACE FUNCTION %1$I.v2_strategy_ready_sync_row() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,%1$I,pg_temp AS $fn$
BEGIN
    IF TG_OP='DELETE' THEN
        DELETE FROM v2_strategy_ready
        WHERE (consumer,signal_id)=(OLD.consumer,OLD.signal_id);
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' AND (OLD.consumer,OLD.signal_id) IS DISTINCT FROM (NEW.consumer,NEW.signal_id) THEN
        DELETE FROM v2_strategy_ready
        WHERE (consumer,signal_id)=(OLD.consumer,OLD.signal_id);
    END IF;
    IF NEW.completed_at IS NULL THEN
        -- A membership-preserving lease/ACK does not rewrite ready rows.
        -- The probe also repairs an accidentally missing projection on update.
        IF NOT EXISTS (SELECT FROM v2_strategy_ready
                       WHERE (consumer,signal_id)=(NEW.consumer,NEW.signal_id)) THEN
            INSERT INTO v2_strategy_ready(consumer,signal_id)
            VALUES (NEW.consumer,NEW.signal_id) ON CONFLICT DO NOTHING;
        END IF;
    ELSE
        DELETE FROM v2_strategy_ready
        WHERE (consumer,signal_id)=(NEW.consumer,NEW.signal_id);
    END IF;
    RETURN NEW;
END;
$fn$;
$ddl$,ns);
IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='v2_strategy_tasks'::regclass
               AND tgname='v2_strategy_ready_sync' AND NOT tgisinternal) THEN
    EXECUTE 'CREATE TRIGGER v2_strategy_ready_sync AFTER INSERT OR UPDATE OR DELETE
             ON v2_strategy_tasks FOR EACH ROW EXECUTE FUNCTION v2_strategy_ready_sync_row()';
END IF;
EXECUTE 'ALTER TABLE v2_strategy_tasks ENABLE ALWAYS TRIGGER v2_strategy_ready_sync';

EXECUTE format($ddl$
CREATE OR REPLACE FUNCTION %1$I.v2_strategy_ready_backfill(batch_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,%1$I,pg_temp AS $fn$
DECLARE copied integer;
BEGIN
    IF batch_limit IS NULL OR batch_limit<1 OR batch_limit>1000 THEN
        RAISE EXCEPTION 'READY_BACKFILL_LIMIT_INVALID';
    END IF;
    -- Lock canonical tasks first, just like the synchronizing trigger. No
    -- high-water cursor: skipped/in-flight rows are revisited on the next call.
    WITH missing AS MATERIALIZED (
        SELECT t.consumer,t.signal_id FROM v2_strategy_tasks t
        WHERE t.completed_at IS NULL
        AND NOT EXISTS (SELECT FROM v2_strategy_ready q
                        WHERE (q.consumer,q.signal_id)=(t.consumer,t.signal_id))
        ORDER BY t.consumer,t.signal_id LIMIT batch_limit FOR UPDATE OF t SKIP LOCKED
    )
    INSERT INTO v2_strategy_ready(consumer,signal_id)
    SELECT consumer,signal_id FROM missing ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS copied=ROW_COUNT;
    RETURN copied;
END;
$fn$;
$ddl$,ns);
EXECUTE format($ddl$
CREATE OR REPLACE FUNCTION %1$I.v2_strategy_ready_enable() RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,%1$I,pg_temp AS $fn$
BEGIN
    -- Short metadata handover; callers MUST set a bounded lock_timeout.
    -- Lock order matches task mutation -> projection mutation.
    LOCK TABLE v2_strategy_tasks IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE v2_strategy_ready IN SHARE ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM pg_trigger
                   WHERE tgrelid='v2_strategy_tasks'::regclass
                   AND tgname='v2_strategy_ready_sync' AND tgenabled='A'
                   AND tgtype=29 AND tgqual IS NULL AND tgnargs=0 AND tgattr=''
                   AND tgfoid='v2_strategy_ready_sync_row()'::regprocedure
                   AND NOT tgisinternal) THEN
        RAISE EXCEPTION 'READY_SYNC_TRIGGER_INVALID';
    END IF;
    IF EXISTS (
        SELECT FROM v2_strategy_tasks t WHERE t.completed_at IS NULL
        AND NOT EXISTS (SELECT FROM v2_strategy_ready q
                        WHERE (q.consumer,q.signal_id)=(t.consumer,t.signal_id))
    ) OR EXISTS (
        SELECT FROM v2_strategy_ready q
        LEFT JOIN v2_strategy_tasks t
            ON (q.consumer,q.signal_id)=(t.consumer,t.signal_id)
        WHERE t.signal_id IS NULL OR t.completed_at IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'READY_PROJECTION_INCOMPLETE';
    END IF;
    UPDATE v2_strategy_ready_control SET enabled=true,validated_at=clock_timestamp()
    WHERE singleton;
    IF NOT FOUND THEN RAISE EXCEPTION 'READY_CONTROL_MISSING'; END IF;
    RETURN true;
END;
$fn$;
$ddl$,ns);
END;
$migration$;
REVOKE ALL ON v2_strategy_ready,v2_strategy_ready_control FROM PUBLIC;
REVOKE ALL ON FUNCTION v2_strategy_ready_backfill(integer),v2_strategy_ready_enable() FROM PUBLIC;
-- Fixed triggers do not drift with the amount of retained task history.
ALTER TABLE v2_strategy_tasks SET (
    autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=100000
);

-- Fresh schemas are empty; old deployments use the separate staged migration.
SELECT v2_strategy_ready_enable();

-- Immutable producer confirmation, not a market tick history store.
CREATE TABLE v2_producer_batches (
    source TEXT NOT NULL CHECK (source IN ('s0','s2','s3')),
    environment TEXT NOT NULL CHECK (environment IN ('SANDBOX','LIVE')),
    frame_id TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms >= 0),
    signal_ids JSONB NOT NULL CHECK (jsonb_typeof(signal_ids)='array'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source,environment,frame_id)
);
CREATE TRIGGER v2_producer_batch_immutable BEFORE UPDATE OR DELETE ON v2_producer_batches
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Frame receipt binds lifecycle history and producer batch in one transaction.
CREATE TABLE v2_s3_frames (
    source TEXT NOT NULL DEFAULT 's3' CHECK (source='s3'),
    environment TEXT NOT NULL CHECK (environment IN ('SANDBOX','LIVE')),
    frame_id TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    config JSONB NOT NULL CHECK (jsonb_typeof(config)='object'),
    emitted_events JSONB NOT NULL CHECK (jsonb_typeof(emitted_events)='array'),
    state_id UUID NOT NULL,
    state_version BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (environment,frame_id),
    FOREIGN KEY (state_id,state_version) REFERENCES v2_state_history(state_id,version),
    FOREIGN KEY (source,environment,frame_id) REFERENCES v2_producer_batches(source,environment,frame_id)
        DEFERRABLE INITIALLY DEFERRED
);
CREATE TRIGGER v2_s3_frames_immutable BEFORE UPDATE OR DELETE ON v2_s3_frames
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();

-- Market payload lives in ClickHouse; PG owns delivery and failure evidence.
CREATE TABLE v2_candle_deliveries (
    environment TEXT NOT NULL CHECK (environment IN ('SANDBOX','LIVE')),
    frame_id TEXT NOT NULL,
    observed_at_ms BIGINT NOT NULL CHECK (observed_at_ms>=0),
    expires_at_ms BIGINT NOT NULL CHECK (expires_at_ms>observed_at_ms),
    max_age_ms BIGINT NOT NULL CHECK (max_age_ms>0),
    archive_digest TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','ACKNOWLEDGED','QUARANTINED')),
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts>=0),
    PRIMARY KEY(environment,frame_id),
    CHECK ((lease_token IS NULL)=(lease_until IS NULL))
);
CREATE INDEX v2_candle_deliveries_pending ON v2_candle_deliveries(environment,observed_at_ms,frame_id) WHERE status='PENDING';
CREATE INDEX v2_candle_deliveries_latest ON v2_candle_deliveries(environment,observed_at_ms DESC,frame_id DESC);
CREATE TABLE v2_candle_delivery_events (
    event_id UUID PRIMARY KEY,
    environment TEXT NOT NULL,
    frame_id TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('ACKNOWLEDGED','EXPIRED_UNPUBLISHED','SUPERSEDED_UNPUBLISHED','ARCHIVE_CORRUPT','PUBLISHED_INPUT_CONFLICT','POLICY_CHANGED_UNPUBLISHED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(environment,frame_id) REFERENCES v2_candle_deliveries(environment,frame_id)
);
CREATE TRIGGER v2_candle_delivery_events_immutable BEFORE UPDATE OR DELETE ON v2_candle_delivery_events
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE INDEX v2_candle_quarantine_scan ON v2_candle_delivery_events(environment,created_at,event_id)
WHERE outcome<>'ACKNOWLEDGED';

CREATE FUNCTION v2_guard_candle_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'delivery history cannot be deleted'; END IF;
    IF (NEW.environment,NEW.frame_id,NEW.observed_at_ms,NEW.expires_at_ms,NEW.archive_digest,NEW.input_digest,NEW.max_age_ms)
        IS DISTINCT FROM (OLD.environment,OLD.frame_id,OLD.observed_at_ms,OLD.expires_at_ms,OLD.archive_digest,OLD.input_digest,OLD.max_age_ms)
        OR OLD.status<>'PENDING' THEN RAISE EXCEPTION 'delivery identity and terminal state are immutable'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER v2_candle_delivery_guard BEFORE UPDATE OR DELETE ON v2_candle_deliveries
FOR EACH ROW EXECUTE FUNCTION v2_guard_candle_delivery();

CREATE TABLE v2_public_market_budgets (
    scope TEXT PRIMARY KEY,
    weight_limit INTEGER NOT NULL CHECK (weight_limit>0),
    window_id BIGINT NOT NULL DEFAULT 0,
    used_weight INTEGER NOT NULL DEFAULT 0 CHECK (used_weight>=0),
    blocked_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity'
);

-- Operational evidence is independent of financial intents. Delivery is at-least-once.
CREATE TABLE v2_operational_outbox (
    event_id UUID PRIMARY KEY,
    scope_id TEXT NOT NULL CHECK (scope_id IN ('SANDBOX','LIVE')),
    dedup_key TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('MARKET_FAILURE','MARKET_RECOVERED','CANDLE_QUARANTINED','ACCOUNT_INVENTORY','PROTECTION_RECOVERY')),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload)='object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(scope_id,dedup_key)
);
CREATE TRIGGER v2_operational_outbox_immutable BEFORE UPDATE OR DELETE ON v2_operational_outbox
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE INDEX v2_market_incident_history ON v2_operational_outbox(scope_id,event_type,created_at,event_id);
CREATE TABLE v2_operational_receipts (
    consumer TEXT NOT NULL,
    event_id UUID NOT NULL REFERENCES v2_operational_outbox(event_id),
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(consumer,event_id)
);
CREATE TRIGGER v2_operational_receipts_immutable BEFORE UPDATE OR DELETE ON v2_operational_receipts
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_operational_attempts (
    consumer TEXT NOT NULL,
    event_id UUID NOT NULL REFERENCES v2_operational_outbox(event_id),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK(attempts>=0),
    error_code TEXT,
    PRIMARY KEY(consumer,event_id),
    CHECK ((lease_token IS NULL)=(lease_until IS NULL))
);
CREATE INDEX v2_operational_attempts_due ON v2_operational_attempts(consumer,next_attempt_at,event_id);
CREATE VIEW v2_operational_sandbox_outbox AS SELECT * FROM v2_operational_outbox WHERE scope_id='SANDBOX';
CREATE VIEW v2_operational_live_outbox AS SELECT * FROM v2_operational_outbox WHERE scope_id='LIVE';

-- Reference-notional admission budget, not exchange margin or live mark exposure.
CREATE TABLE v2_risk_accounts (
    scope TEXT PRIMARY KEY,
    version BIGINT NOT NULL CHECK(version>0),
    last_reserved_at TIMESTAMPTZ
);
CREATE TABLE v2_risk_policies (
    scope TEXT NOT NULL REFERENCES v2_risk_accounts(scope),
    version BIGINT NOT NULL CHECK(version>0),
    config JSONB NOT NULL CHECK(jsonb_typeof(config)='object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(scope,version)
);
ALTER TABLE v2_risk_accounts ADD FOREIGN KEY(scope,version) REFERENCES v2_risk_policies(scope,version) DEFERRABLE INITIALLY DEFERRED;
CREATE TRIGGER v2_risk_policies_immutable BEFORE UPDATE OR DELETE ON v2_risk_policies
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TRIGGER v2_risk_accounts_no_delete BEFORE DELETE ON v2_risk_accounts
FOR EACH ROW EXECUTE FUNCTION v2_reject_mutation();
CREATE TABLE v2_risk_reservations (
    episode_id UUID PRIMARY KEY REFERENCES v2_episodes(episode_id),
    scope TEXT NOT NULL,
    policy_version BIGINT NOT NULL,
    notional NUMERIC(38,18) NOT NULL CHECK(notional>0),
    reference JSONB NOT NULL CHECK(jsonb_typeof(reference)='object'),
    status TEXT NOT NULL DEFAULT 'HELD' CHECK(status IN ('HELD','RELEASED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    released_at TIMESTAMPTZ,
    release_reason TEXT CHECK(release_reason IN ('ABORTED','SETTLED')),
    FOREIGN KEY(scope,policy_version) REFERENCES v2_risk_policies(scope,version),
    CHECK((status='HELD' AND released_at IS NULL AND release_reason IS NULL)
       OR (status='RELEASED' AND released_at IS NOT NULL AND release_reason IS NOT NULL))
);
CREATE INDEX v2_risk_held ON v2_risk_reservations(scope,episode_id) WHERE status='HELD';
CREATE FUNCTION v2_guard_risk_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'risk reservation cannot be deleted'; END IF;
    IF OLD.status<>'HELD' OR NEW.status<>'RELEASED' OR
       (to_jsonb(NEW)-ARRAY['status','released_at','release_reason']) IS DISTINCT FROM
       (to_jsonb(OLD)-ARRAY['status','released_at','release_reason']) THEN
       RAISE EXCEPTION 'immutable risk reservation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER v2_risk_reservations_guard BEFORE UPDATE OR DELETE ON v2_risk_reservations
FOR EACH ROW EXECUTE FUNCTION v2_guard_risk_reservation();

-- Dashboard role receives SELECT on this filtered view, never all business state.
CREATE VIEW v2_business_health_dashboard WITH (security_barrier=true) AS
SELECT scope->>'account_id' AS account_id,payload,state_id,scope->>'key' AS health_key
FROM v2_business_state WHERE NOT deleted
  AND scope->>'namespace'='trading-health-v1' AND scope->>'key' IN ('latest','typed-latest')
  AND scope->>'environment'='SANDBOX' AND scope->>'exchange'='BINANCE'
  AND scope->>'product'='FUTURES';

-- Read-only registered strategy identity; never expose configuration or secrets.
CREATE VIEW v2_strategy_deployment_dashboard WITH (security_barrier=true) AS
SELECT b.state_id,b.scope,b.version,
  b.payload->'binding'->'scope' AS account_scope,
  b.payload->'binding'->>'instance_id' AS instance_id,
  b.payload->'binding'->'generation' AS generation,
  b.payload->'binding'->>'mode' AS mode,
  (h.payload=b.payload AND NOT h.deleted AND h.expected_version=b.version-1
    AND h.reason='STRATEGY_DEPLOYMENT_PUBLISHED') AS history_matches
FROM v2_business_state b
LEFT JOIN v2_state_history h ON h.state_id=b.state_id AND h.version=b.version
WHERE NOT b.deleted AND b.scope->>'namespace'='strategy-deployment-v1'
  AND b.scope->>'environment'='SANDBOX' AND b.scope->>'exchange'='BINANCE'
  AND b.scope->>'product'='FUTURES'
  AND b.payload->>'schema'='strategy-deployment-v1';
