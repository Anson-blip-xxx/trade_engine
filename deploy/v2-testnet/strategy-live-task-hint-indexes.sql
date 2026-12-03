-- Execute with psql, outside a transaction, only after the additive hint DDL.
-- Interrupted/incorrect existing indexes are NOT repaired by IF NOT EXISTS;
-- validate with live_task_hints_page before enabling the scheduling fast lane.
-- Building partial indexes still reads task history: this is NOT production
-- latency acceptance. Observe disk/I/O, and do not build both concurrently.
\set ON_ERROR_STOP on
DO $database_guard$
BEGIN
    IF current_database()<>'trade_v2_testnet' OR to_regclass('trade_v2.v2_strategy_tasks') IS NULL THEN
        RAISE EXCEPTION 'LIVE_TASK_HINT_DATABASE_SCOPE_INVALID';
    END IF;
END;
$database_guard$;
-- CONCURRENTLY also waits for old writer/snapshot transactions. Permit one
-- bounded worker cycle without terminating the index after its table scan.
-- This is not the short-lock timeout used for the additive table DDL.
SET lock_timeout='60s';
SET statement_timeout='15min';
SET maintenance_work_mem='64MB';
SET max_parallel_maintenance_workers=0;
CREATE INDEX CONCURRENTLY IF NOT EXISTS v2_strategy_tasks_live_first
ON trade_v2.v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,signal_id)
WHERE completed_at IS NULL AND attempts=0 AND queue_expiry_ms IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS v2_strategy_tasks_live_market_retry
ON trade_v2.v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id)
WHERE completed_at IS NULL AND attempts>0 AND queue_expiry_ms IS NOT NULL
AND error_code IN ('CANDLE_ARCHIVE_STALE','CANDLE_HISTORY_INCOMPLETE');
