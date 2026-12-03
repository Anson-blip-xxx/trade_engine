"""Typed receipt lookup with a bounded primary-key seek, never authorization.

For a newly activated consumer, stale PostgreSQL statistics can estimate only
one row and choose the reporting index (consumer, completed_at, signal_id) for
an exact UUID lookup. That walks the consumer's history for every missing
receipt. An ordered successor seek instead retains the primary-key ordering.
The successor is only a probe: exact identity equality is mandatory before its
contents are returned. Existing callers still verify all immutable evidence.
"""

from uuid import UUID

from v2_core.state import normalized

_LOOKUP = (
    "SELECT signal_id::text AS receipt_signal_id,outcome,intent_id::text,reason "
    "FROM v2_signal_receipts WHERE consumer=%s AND signal_id>=%s::uuid "
    "ORDER BY v2_signal_receipts.signal_id LIMIT 1"
)


def read_strategy_receipt(conn, consumer, signal_id):
    """Return the original three fields for this exact scoped UUID, or None.

    Keep the equality check outside SQL: pushing it into the lookup would let
    the optimizer replace the ordered seek with the original unbounded plan.
    No lock, receipt, validation result or current-time permission is cached.
    """
    normalized(consumer)
    identity = str(UUID(str(signal_id)))
    row = conn.execute(_LOOKUP, (consumer, identity)).fetchone()
    if row is None or row[0] != identity:
        return None
    return tuple(row[1:])
