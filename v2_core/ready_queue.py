"""Optional hot task projection; original tasks and leases remain authoritative."""

from uuid import UUID

from psycopg import Error


def queue_mode(connect):
    """Fail back to the original canonical query, never infer an empty queue.

    The enable function verifies set equality under table locks once backfill
    finishes. Transactional triggers maintain that invariant thereafter. A
    missing/unready migration, disabled trigger or failed read must not hide
    canonical tasks. This read is advisory and never grants order authority.
    """
    try:
        with connect() as conn:
            conn.execute("SET LOCAL statement_timeout='200ms'")
            conn.execute("SET LOCAL lock_timeout='50ms'")
            relations = conn.execute(
                "SELECT to_regclass('v2_strategy_ready_control'),"
                "to_regclass('v2_strategy_ready')"
            ).fetchone()
            if relations is None or any(item is None for item in relations):
                return "CANONICAL", "READY_SCHEMA_ABSENT"
            row = conn.execute(
                """SELECT c.enabled AND c.validated_at IS NOT NULL AND EXISTS (
                    SELECT FROM pg_trigger g JOIN pg_proc f ON f.oid=g.tgfoid
                    WHERE g.tgrelid='v2_strategy_tasks'::regclass
                    AND g.tgname='v2_strategy_ready_sync' AND g.tgenabled='A'
                    AND g.tgtype=29 AND g.tgqual IS NULL AND g.tgnargs=0 AND g.tgattr=''
                    AND NOT g.tgisinternal AND f.proname='v2_strategy_ready_sync_row'
                    AND f.pronamespace=(SELECT relnamespace FROM pg_class
                        WHERE oid='v2_strategy_tasks'::regclass))
                FROM v2_strategy_ready_control c WHERE c.singleton"""
            ).fetchone()
        return (
            ("READY", "VALIDATED_TRANSACTIONAL_PROJECTION")
            if row == (True,)
            else ("CANONICAL", "READY_NOT_ENABLED_OR_TRIGGER_INVALID")
        )
    except Error:
        # The failed transaction has rolled back before using the original
        # query. Do not soften claim/ACK errors or change task leases.
        return "CANONICAL", "READY_CHECK_UNAVAILABLE"


READY_CTE = """ready AS MATERIALIZED (
    SELECT consumer,signal_id FROM v2_strategy_ready WHERE consumer=%s),
    candidate_keys AS MATERIALIZED (
        SELECT original.consumer,original.signal_id,original.completed_at
        FROM ready q CROSS JOIN LATERAL (
            SELECT task.* FROM v2_strategy_tasks task
            WHERE task.consumer=q.consumer AND task.signal_id=q.signal_id
            OFFSET 0) original
        WHERE original.completed_at IS NULL
        AND original.next_attempt_at<=clock_timestamp()
        AND (original.lease_until IS NULL OR original.lease_until<clock_timestamp())
    ),"""
# The LATERAL probe above is read-only. Lock only the final base relation t,
# after ranking and LIMIT; locking the probe alias would lock every candidate.
READY_SOURCE = """candidate_keys q JOIN v2_strategy_tasks t
    ON t.consumer=q.consumer AND t.signal_id=q.signal_id"""
# Every materialized candidate has completed_at=NULL. Null-safe equality both
# rechecks the canonical row after a concurrent change and keeps this final
# point lookup from turning into a scan of the historical partial due index.
READY_COMPLETION_CHECK = "t.completed_at IS NOT DISTINCT FROM q.completed_at"

# The range + ordered LIMIT guarantees a composite-PK seek even when stale
# per-consumer statistics would turn UUID equality/ANY into a whole-consumer
# index scan. Nearest successor is not membership: equality below is essential.
# The physical locator exists only inside this *one SQL statement*. It is never
# stored or reused as identity; final canonical predicates/locks remain required.
BOUNDED_TASKS_CTE = """bounded_tasks AS MATERIALIZED (
    SELECT p.signal_id,t.ctid AS task_tid FROM unnest(%s::uuid[]) p(signal_id)
    CROSS JOIN LATERAL (
        SELECT task.signal_id,task.ctid FROM v2_strategy_tasks task
        WHERE task.consumer=%s AND task.signal_id>=p.signal_id
        ORDER BY task.signal_id LIMIT 1) t
    WHERE t.signal_id=p.signal_id),"""
BOUNDED_TASKS_SOURCE = "bounded_tasks q JOIN v2_strategy_tasks t ON t.ctid=q.task_tid"

# Progress is derived from canonical attempts/completion, never from projection
# membership, absence, due time or the UUID chosen by a priority sort. LIMIT is
# inside each LATERAL probe so even bad consumer statistics cannot scan history.
_LIVE_ATTEMPTED_SQL = """SELECT p.signal_id::text FROM unnest(%s::uuid[]) p(signal_id)
    CROSS JOIN LATERAL (
        SELECT t.signal_id,t.attempts,t.completed_at FROM v2_strategy_tasks t
        WHERE t.consumer=%s AND t.signal_id>=p.signal_id
        ORDER BY t.signal_id LIMIT 1) t
    WHERE t.signal_id=p.signal_id AND (t.attempts>0 OR t.completed_at IS NOT NULL)"""


def _live_head(conn, *, source, environment, now, size):
    """Revisit a bounded valid prefix, without moving any rotation cursor."""
    return conn.execute(
        "SELECT signal_id,((snapshot->>'expires_at_ms')::bigint) AS expiry "
        "FROM v2_inbound_signals WHERE source=%s AND environment=%s "
        "AND ((snapshot->>'expires_at_ms')::bigint)>%s "
        "ORDER BY ((snapshot->>'expires_at_ms')::bigint),signal_id LIMIT %s",
        (source, environment, now, size),
    ).fetchall()


def bounded_discovery_page(conn, *, consumer, source, environment, now, size=100):
    """Read a rotating page plus the current head before bounded task probes.

    A late commit behind the cursor must not wait a full rotation of the live
    set. Revisit its earliest valid prefix each time, retaining rotation for
    fairness beyond that prefix. Each physical read is bounded by size; their
    deduplicated union is at most 2*size. Only the rotating page advances the
    cursor. All returned identities and this checkpoint must commit together.
    """
    if type(size) is not int or not 1 <= size <= 200 or type(now) is not int or now < 0:
        raise ValueError("BOUNDED_DISCOVERY_PAGE_REQUIRED")
    key = (consumer, source, environment)
    conn.execute(
        "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment) "
        "VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
        key,
    )
    expiry, identity = conn.execute(
        "SELECT discovery_expiry_ms,discovery_signal_id FROM v2_strategy_claim_cursors "
        "WHERE (consumer,source,environment)=(%s,%s,%s) FOR UPDATE",
        key,
    ).fetchone()
    after = expiry is not None and expiry > now
    rows = conn.execute(
        "SELECT signal_id,((snapshot->>'expires_at_ms')::bigint) AS expiry "
        "FROM v2_inbound_signals WHERE source=%s AND environment=%s "
        "AND ((snapshot->>'expires_at_ms')::bigint)>%s "
        + (
            "AND (((snapshot->>'expires_at_ms')::bigint),signal_id)>(%s,%s::uuid) "
            if after
            else ""
        )
        + "ORDER BY ((snapshot->>'expires_at_ms')::bigint),signal_id LIMIT %s",
        (source, environment, now, *((expiry, identity) if after else ()), size),
    ).fetchall()
    head = (
        _live_head(conn, source=source, environment=environment, now=now, size=size)
        if after
        else rows
    )
    next_cursor = (rows[-1][1], rows[-1][0]) if len(rows) == size else (None, None)
    conn.execute(
        "UPDATE v2_strategy_claim_cursors SET discovery_expiry_ms=%s,discovery_signal_id=%s,"
        "updated_at=clock_timestamp() WHERE (consumer,source,environment)=(%s,%s,%s)",
        (*next_cursor, *key),
    )
    return list(dict.fromkeys(row[0] for row in rows + head))


def checkpoint_claim_live(conn, *, consumer, source, environment, cursor):
    """Non-authoritative progress, in the same transaction as the task claim."""
    conn.execute(
        "UPDATE v2_strategy_claim_cursors SET live_expiry_ms=%s,live_signal_id=%s,"
        "updated_at=clock_timestamp() WHERE (consumer,source,environment)=(%s,%s,%s)",
        (*cursor, consumer, source, environment),
    )


def claim_live_progress(page, *, signal_id=None):
    """Advance only the contiguous attempted prefix, in the claim transaction.

    A priority-selected high UUID cannot certify earlier unseen first attempts.
    A detached in-batch scan keeps its progress local; the next refresh/job must
    revisit the persisted hole. Missing metadata is not proof of progress.
    """
    done = page.get("live_contiguous_done")
    if done is None:
        return None
    positions = page["live_positions"]
    if signal_id is not None:
        if signal_id not in positions:
            # A busy head must not prevent wrap at an already-proven finite
            # tail (including an empty tail). Otherwise continuously appended
            # high UUIDs can keep a late commit outside the head unseen forever.
            if page["live_tail"] != (None, None) or any(
                str(identity) not in done for identity in page["live_rotating_ids"]
            ):
                return None
        else:
            done.add(signal_id)
    if not page["live_progress_attached"]:
        return None
    cursor = page["live_checkpoint"]
    for identity in page["live_rotating_ids"]:
        identity = str(identity)
        if identity not in done:
            break
        cursor = positions[identity]
    else:
        if signal_id is None or page["live_tail"] == (None, None):
            # A fully-attempted finite tail can wrap without waiting for an
            # empty claim: head retries may keep every claim nonempty. No-due
            # alone is insufficient; leased/future/missing attempt=0 is a hole.
            cursor = page["live_tail"]
    return cursor if cursor != page["live_checkpoint"] else None


def bounded_claim_page(
    conn,
    *,
    consumer,
    source,
    environment,
    now,
    mode,
    size=100,
    advance_live=True,
    live_scan_after=None,
):
    """Two independent seek windows; cursors are hints, never task authority.

    The live lane prevents an old, large ready set from delaying current input.
    Its bounded head is revisited independently of the rotating cursor so a
    late input with short remaining validity does not wait for a full wrap.
    The UUID lane revisits retries, lease releases and late commits on wrap.
    Every page is physically limited *before* due/source checks and ranking.
    Alternating preference reserves progress for both lanes. The caller must
    recheck and lock canonical tasks; this function does not acquire a lease.
    Cursor writes share the caller's claim transaction and therefore roll back
    on any failed claim, without acknowledging or skipping business work.
    """
    if (
        mode not in {"READY", "CANONICAL"}
        or type(size) is not int
        or not 1 <= size <= 200
        or type(now) is not int
        or now < 0
        or type(advance_live) is not bool
        or (
            live_scan_after is not None
            and (
                advance_live
                or type(live_scan_after) is not tuple
                or len(live_scan_after) != 2
            )
        )
    ):
        raise ValueError("BOUNDED_CLAIM_PAGE_REQUIRED")
    if live_scan_after is not None and live_scan_after != (None, None):
        scan_expiry, scan_identity = live_scan_after
        if (
            type(scan_expiry) is not int
            or scan_expiry < 0
            or type(scan_identity) not in (str, UUID)
        ):
            raise ValueError("BOUNDED_CLAIM_PAGE_REQUIRED")
        try:
            UUID(str(scan_identity))
        except ValueError:
            raise ValueError("BOUNDED_CLAIM_PAGE_REQUIRED") from None
    key = (consumer, source, environment)
    conn.execute(
        "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment) "
        "VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
        key,
    )
    expiry, live_id, ready_id, prefer_history = conn.execute(
        "SELECT live_expiry_ms,live_signal_id,ready_signal_id,prefer_history "
        "FROM v2_strategy_claim_cursors "
        "WHERE (consumer,source,environment)=(%s,%s,%s) FOR UPDATE",
        key,
    ).fetchone()
    # A seek cursor behind the moving current-time boundary has no value.
    durable_after = expiry is not None and expiry > now
    seek_expiry, seek_id = (
        (expiry, live_id) if live_scan_after is None else live_scan_after
    )
    live_after = seek_expiry is not None and seek_expiry > now
    live = conn.execute(
        "SELECT signal_id,((snapshot->>'expires_at_ms')::bigint) AS expiry "
        "FROM v2_inbound_signals WHERE source=%s AND environment=%s "
        "AND ((snapshot->>'expires_at_ms')::bigint)>%s "
        + (
            "AND (((snapshot->>'expires_at_ms')::bigint),signal_id)>(%s,%s::uuid) "
            if live_after
            else ""
        )
        + "ORDER BY ((snapshot->>'expires_at_ms')::bigint),signal_id LIMIT %s",
        (
            source,
            environment,
            now,
            *((seek_expiry, seek_id) if live_after else ()),
            size,
        ),
    ).fetchall()
    head = (
        _live_head(conn, source=source, environment=environment, now=now, size=size)
        if live_after
        else live
    )
    # If the projection is unavailable, scan canonical identities with the same
    # physical bound, filtering completed tasks only in the final lease query.
    relation = "v2_strategy_ready" if mode == "READY" else "v2_strategy_tasks"
    history = conn.execute(
        f"SELECT signal_id FROM {relation} WHERE consumer=%s "
        + ("AND signal_id>%s::uuid " if ready_id is not None else "")
        + "ORDER BY signal_id LIMIT %s",
        (consumer, *((ready_id,) if ready_id is not None else ()), size),
    ).fetchall()
    next_live = (live[-1][1], live[-1][0]) if len(live) == size else (None, None)
    next_ready = history[-1][0] if len(history) == size else None
    rotating_ids = [row[0] for row in live]
    rotating_keys = {str(identity) for identity in rotating_ids}
    # The runtime uses size=100. Larger compatibility pages remain bounded by
    # the existing size<=200 contract; no new raw task/history scan is added.
    contiguous_done = {
        row[0]
        for row in conn.execute(
            _LIVE_ATTEMPTED_SQL, (rotating_ids, consumer)
        ).fetchall()
        if row[0] in rotating_keys
    }
    conn.execute(
        "UPDATE v2_strategy_claim_cursors SET live_expiry_ms=%s,live_signal_id=%s,"
        "ready_signal_id=%s,prefer_history=%s,updated_at=clock_timestamp() "
        "WHERE (consumer,source,environment)=(%s,%s,%s)",
        (
            *(next_live if advance_live else (expiry, live_id)),
            next_ready,
            not prefer_history,
            *key,
        ),
    )
    head_ids = [row[0] for row in head]
    live_ids = list(dict.fromkeys(rotating_ids + head_ids))
    history_ids = [row[0] for row in history]
    return {
        "signal_ids": list(dict.fromkeys(live_ids + history_ids)),
        "preferred_ids": history_ids if prefer_history else live_ids,
        "prefer_history": prefer_history,
        "live_ids": live_ids,
        "live_head_ids": head_ids,
        "live_rotating_ids": rotating_ids,
        "history_ids": history_ids,
        "live_positions": {str(row[0]): (row[1], row[0]) for row in live},
        "live_tail": next_live,
        "live_checkpoint": (expiry, live_id) if durable_after else (None, None),
        "live_contiguous_done": contiguous_done,
        "live_progress_attached": live_scan_after is None,
        "live_scanned": len(live_ids),
        "live_head_scanned": len(head),
        "live_rotating_scanned": len(live),
        "history_scanned": len(history),
    }
