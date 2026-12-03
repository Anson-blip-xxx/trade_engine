-- Additive metadata only. Apply with short lock_timeout/statement_timeout.
-- No history rewrite/backfill and no index build in this short DDL transaction.
-- Online indexes are in deploy/v2-testnet/strategy-live-task-hint-indexes.sql.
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
