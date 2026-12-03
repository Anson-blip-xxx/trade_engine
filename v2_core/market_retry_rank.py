"""Optional ordering of one bounded quant retry page by current PG heads.

A head is only a scheduling hint. No timestamp here grants freshness, a lease,
or permission to trade; the canonical claim and strict market reader still own
those checks. The caller supplies the existing oldest-due page unchanged.
"""

from uuid import UUID

from psycopg import Error

HEAD_RANK_SQL = """WITH wanted AS MATERIALIZED (
    SELECT signal_id,ordinal FROM unnest(%s::uuid[]) WITH ORDINALITY p(signal_id,ordinal)
    LIMIT 100)
SELECT p.signal_id,CASE WHEN h.status='CURRENT' AND h.observed_at_ms>=0
                            AND h.observed_at_ms<=%s THEN h.observed_at_ms END
FROM wanted p
LEFT JOIN LATERAL (
    SELECT source,environment,snapshot->>'symbol' AS symbol
    FROM v2_inbound_signals WHERE signal_id=p.signal_id LIMIT 1 OFFSET 0
) s ON true
LEFT JOIN LATERAL (
    SELECT status,observed_at_ms FROM v2_market_symbol_heads
    WHERE environment='SANDBOX' AND symbol=s.symbol
      AND s.source='quant' AND s.environment='SANDBOX' LIMIT 1 OFFSET 0
) h ON true
ORDER BY p.ordinal"""


def rank_market_retries(conn, identities, *, source, environment, now):
    """Return the same <=100 identities, stably ordered; failure keeps input."""
    if (
        type(identities) is not list
        or len(identities) > 100
        or type(now) is not int
        or not 0 <= now < 2**63
        or any(type(value) not in (str, UUID) for value in identities)
    ):
        raise ValueError("MARKET_RETRY_RANK_BOUNDS_REQUIRED")
    try:
        keys = [UUID(str(value)) for value in identities]
    except ValueError:
        raise ValueError("MARKET_RETRY_RANK_BOUNDS_REQUIRED") from None
    if len(set(keys)) != len(keys):
        raise ValueError("MARKET_RETRY_RANK_BOUNDS_REQUIRED")
    original = list(identities)
    if source != "quant" or environment != "SANDBOX":
        return original, "DISABLED"
    if not identities:
        return original, "EMPTY"
    try:
        with conn.transaction():
            # pg_settings exposes timeout values in milliseconds. Never extend
            # a tighter caller timeout; a failed read/restore rolls back this
            # entire savepoint, including the temporary timeout settings.
            previous = conn.execute(
                "SELECT (SELECT setting::int FROM pg_settings WHERE name='statement_timeout'),"
                "(SELECT setting::int FROM pg_settings WHERE name='lock_timeout')"
            ).fetchone()
            limits = tuple(
                min(value, cap) if value > 0 else cap
                for value, cap in zip(previous, (100, 50), strict=True)
            )
            conn.execute(
                "SELECT set_config('statement_timeout',%s,true),"
                "set_config('lock_timeout',%s,true)",
                tuple(f"{value}ms" for value in limits),
            )
            rows = conn.execute(HEAD_RANK_SQL, (keys, now)).fetchall()
            scores = {}
            for identity, observed in rows:
                if (
                    identity in scores
                    or identity not in keys
                    or (
                        observed is not None
                        and (type(observed) is not int or not 0 <= observed <= now)
                    )
                ):
                    raise ValueError("MARKET_RETRY_RANK_RESULT_INVALID")
                scores[identity] = observed
            if len(scores) != len(keys):
                raise ValueError("MARKET_RETRY_RANK_RESULT_INVALID")
            conn.execute(
                "SELECT set_config('statement_timeout',%s,true),"
                "set_config('lock_timeout',%s,true)",
                tuple(f"{value}ms" for value in previous),
            )
        # Stable sorting retains original expiry/due/identity order for equal
        # heads and all missing, non-CURRENT, foreign or future observations.
        order = sorted(
            range(len(keys)),
            key=lambda index: (
                scores[keys[index]] is None,
                -(scores[keys[index]] or 0),
            ),
        )
        return [original[index] for index in order], "HEAD_ORDERED"
    except (Error, TypeError, ValueError):
        return original, "MARKET_RETRY_RANK_UNAVAILABLE"
