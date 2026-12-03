-- Offline/fresh-schema indexes only. Never run this form on production history.
-- Use the separate CONCURRENTLY deployment file for an existing populated DB.
CREATE INDEX IF NOT EXISTS v2_strategy_tasks_live_first
ON v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,signal_id)
WHERE completed_at IS NULL AND attempts=0 AND queue_expiry_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS v2_strategy_tasks_live_market_retry
ON v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id)
WHERE completed_at IS NULL AND attempts>0 AND queue_expiry_ms IS NOT NULL
AND error_code IN ('CANDLE_ARCHIVE_STALE','CANDLE_HISTORY_INCOMPLETE');
