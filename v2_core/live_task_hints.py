"""Bounded current task sets, not cursor progress or execution permission.

Every call freshly selects canonical never-attempted tasks. Claiming one removes
it from the partial index, so late commits behind any UUID/expiry cursor remain
visible. Due/lease/source/freshness and execution fences MUST be rechecked by the
ordinary canonical claim. The historical/raw fallback remains independent.
"""

import re

from psycopg import Error

_FIRST = "v2_strategy_tasks_live_first"
_RETRY = "v2_strategy_tasks_live_market_retry"
_KEYS = ["consumer", "queue_source", "queue_environment", "queue_expiry_ms"]
_FIRST_PREDICATE = "completed_atisnullandattempts=0andqueue_expiry_msisnotnull"
_RETRY_PREDICATE = (
    "completed_atisnullandattempts>0andqueue_expiry_msisnotnulland"
    "error_code=anyarray['candle_archive_stale'::text,'candle_history_incomplete'::text]"
)

_CAPABILITIES_SQL = """SELECT
    (SELECT count(*)=3 FROM pg_attribute WHERE attrelid=to_regclass('v2_strategy_tasks')
     AND NOT attisdropped AND ((attname IN ('queue_source','queue_environment') AND atttypid='text'::regtype)
       OR (attname='queue_expiry_ms' AND atttypid='bigint'::regtype))),
    EXISTS(SELECT FROM pg_trigger g JOIN pg_proc f ON f.oid=g.tgfoid
     WHERE g.tgrelid=to_regclass('v2_strategy_tasks')
       AND g.tgname='v2_strategy_live_hint_sync' AND g.tgenabled='A'
       AND g.tgtype=23 AND g.tgqual IS NULL AND g.tgnargs=0 AND g.tgattr=''
       AND NOT g.tgisinternal AND f.proname='v2_strategy_live_hint_sync_row'
       AND NOT f.prosecdef
       AND f.pronamespace=(SELECT relnamespace FROM pg_class WHERE oid=g.tgrelid)),
    (SELECT coalesce(jsonb_agg(jsonb_build_object(
       'name',c.relname,'valid',i.indisvalid AND i.indisready AND i.indislive,
       'btree',a.amname='btree','unique',i.indisunique,
       'plain',i.indexprs IS NULL,'key_count',i.indnkeyatts,'all_count',i.indnatts,
       'options',i.indoption::smallint[],
       'default_ops',NOT EXISTS(SELECT FROM unnest(i.indclass::oid[]) op(oid)
                               JOIN pg_opclass cl ON cl.oid=op.oid WHERE NOT cl.opcdefault),
       'default_collations',NOT EXISTS(
           SELECT FROM unnest(i.indkey::smallint[],i.indcollation::oid[]) k(attnum,collation_oid)
           JOIN pg_attribute at ON at.attrelid=i.indrelid AND at.attnum=k.attnum
           WHERE k.collation_oid<>at.attcollation),
       'keys',ARRAY(SELECT at.attname FROM unnest(i.indkey::smallint[]) WITH ORDINALITY k(attnum,n)
                    JOIN pg_attribute at ON at.attrelid=i.indrelid AND at.attnum=k.attnum ORDER BY k.n),
       'predicate',pg_get_expr(i.indpred,i.indrelid))), '[]'::jsonb)
     FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam
     WHERE i.indrelid=to_regclass('v2_strategy_tasks') AND c.relname=ANY(%s::text[]))"""

# A complete ordered successor seek prevents inaccurate equality selectivity
# from choosing an old per-consumer index + sort. The physical LIMIT precedes
# exact scope filtering: another scope's successor is never membership. This
# is a fresh lower-bound read, NOT a saved progress/arrival cursor.
FIRST_SQL = """WITH page AS MATERIALIZED (
SELECT consumer,queue_source,queue_environment,queue_expiry_ms,signal_id FROM v2_strategy_tasks
WHERE (consumer,queue_source,queue_environment,queue_expiry_ms)>(%s,%s,%s,%s)
AND completed_at IS NULL AND attempts=0 AND queue_expiry_ms IS NOT NULL
ORDER BY consumer,queue_source,queue_environment,queue_expiry_ms,signal_id LIMIT %s)
SELECT signal_id FROM page
WHERE consumer=%s AND queue_source=%s AND queue_environment=%s
ORDER BY queue_expiry_ms,signal_id"""
MARKET_RETRY_SQL = """WITH page AS MATERIALIZED (
SELECT consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id FROM v2_strategy_tasks
WHERE (consumer,queue_source,queue_environment,queue_expiry_ms)>(%s,%s,%s,%s)
AND completed_at IS NULL AND attempts>0 AND queue_expiry_ms IS NOT NULL
AND error_code IN ('CANDLE_ARCHIVE_STALE','CANDLE_HISTORY_INCOMPLETE')
ORDER BY consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id LIMIT %s)
SELECT signal_id FROM page
WHERE consumer=%s AND queue_source=%s AND queue_environment=%s
ORDER BY queue_expiry_ms,next_attempt_at,signal_id"""


def _index_valid(row, *, retry):
    keys = _KEYS + (["next_attempt_at"] if retry else []) + ["signal_id"]
    predicate = re.sub(r"[\s()]", "", str(row.get("predicate", ""))).lower()
    return (
        row.get("valid") is True
        and row.get("btree") is True
        and row.get("unique") is False
        and row.get("plain") is True
        and row.get("default_ops") is True
        and row.get("default_collations") is True
        and row.get("keys") == keys
        and row.get("key_count") == row.get("all_count") == len(keys)
        and row.get("options") == [0] * len(keys)
        and predicate == (_RETRY_PREDICATE if retry else _FIRST_PREDICATE)
    )


def _status(row):
    if row is None or row[0] is not True:
        return "LIVE_TASK_HINTS_SCHEMA_UNAVAILABLE"
    if row[1] is not True:
        return "LIVE_TASK_HINTS_TRIGGER_INVALID"
    indexes = {item["name"]: item for item in row[2]}
    if set(indexes) != {_FIRST, _RETRY} or not all(
        _index_valid(indexes[name], retry=name == _RETRY) for name in (_FIRST, _RETRY)
    ):
        return "LIVE_TASK_HINTS_INDEX_INVALID"
    return "READY"


def live_task_hints_page(
    conn, *, consumer, source, environment, now, size=100, rank_market_retry=False
):
    """Read <=100 keys per lane inside a savepoint; errors preserve fallback.

    An empty fallback is explicitly unavailable, NEVER evidence of no backlog.
    No historical scan, high-water mark, authorization cache or cross-IO lease.
    Existing NULL-metadata tasks remain reachable through the original lanes.
    """
    if (
        any(
            type(value) is not str or not value.strip()
            for value in (consumer, source, environment)
        )
        or type(now) is not int
        or not 0 <= now < 2**63
        or type(size) is not int
        or not 1 <= size <= 100
        or type(rank_market_retry) is not bool
    ):
        raise ValueError("LIVE_TASK_HINTS_BOUNDS_REQUIRED")
    empty = {"first_ids": [], "market_retry_ids": []}
    try:
        with conn.transaction():
            status = _status(
                conn.execute(_CAPABILITIES_SQL, ([_FIRST, _RETRY],)).fetchone()
            )
            if status != "READY":
                return {**empty, "status": status}
            args = (
                consumer,
                source,
                environment,
                now,
                size,
                consumer,
                source,
                environment,
            )
            first = conn.execute(FIRST_SQL, args).fetchall()
            retry = conn.execute(MARKET_RETRY_SQL, args).fetchall()
        result = {
            "first_ids": [row[0] for row in first],
            "market_retry_ids": [row[0] for row in retry],
            "status": status,
        }
        if rank_market_retry:
            from v2_core.market_retry_rank import rank_market_retries

            result["market_retry_ids"], result["market_retry_rank_status"] = (
                rank_market_retries(
                    conn,
                    result["market_retry_ids"],
                    source=source,
                    environment=environment,
                    now=now,
                )
            )
        return result
    except Error:
        # A nested transaction rolls back errors without poisoning the caller's
        # original canonical fallback. Do not hide this as healthy zero demand.
        return {**empty, "status": "LIVE_TASK_HINTS_QUERY_UNAVAILABLE"}
