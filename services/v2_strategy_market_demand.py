"""Short, bounded typed requests to the existing asynchronous market hub.

This is scheduling metadata, never a market read or an execution permission.
Only an OPEN-fenced SANDBOX producer may request a catalog-validated symbol.
The hub retains held/TradingView priority and its reserved background slots.
Typed requesters share a non-blocking environment lock and count ALL active
demands before adding one. Legacy writers remain independent: this admission
cap cannot prevent a legacy writer from adding its own higher-priority demand.
No active demand is extended, and expiry is followed by a renewal cooldown.
"""

from dataclasses import dataclass

from services.v2_management_runtime import ManagementBinding
from v2_core.ingress import milliseconds, symbol

_CLOCK = "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint"
_LOCK = "typed-market-refresh:SANDBOX"


@dataclass(frozen=True)
class MarketRefreshPolicy:
    max_active: int = 32
    ttl_ms: int = 30000
    cooldown_ms: int = 60000

    def __post_init__(self):
        if (
            type(self.max_active) is not int
            or not 1 <= self.max_active <= 128
            or type(self.ttl_ms) is not int
            or not 1000 <= self.ttl_ms <= 60000
            or type(self.cooldown_ms) is not int
            or not self.ttl_ms <= self.cooldown_ms <= 300000
        ):
            raise ValueError("TYPED_MARKET_REFRESH_POLICY_INVALID")


class BoundedMarketDemand:
    """Trusted composition port; callers must first validate signal/catalog.

    The factory owns a short transaction. The exact route/account OPEN fence is
    acquired before the environment admission lock or any scheduling write. An
    unavailable fence/DB is surfaced to the producer, which keeps the ORIGINAL
    market error and records only a fixed diagnostic for this optional hint.
    """

    def __init__(self, connect, *, binding, guard, stop, policy=None):
        policy = MarketRefreshPolicy() if policy is None else policy
        if (
            not callable(connect)
            or type(binding) is not ManagementBinding
            or getattr(guard, "_args", None) != binding.guard_args
            or not callable(getattr(guard, "require_transaction", None))
            or not callable(getattr(stop, "is_set", None))
            or type(policy) is not MarketRefreshPolicy
        ):
            raise ValueError("TYPED_MARKET_REFRESH_PORTS_INVALID")
        self.connect, self.binding, self.guard, self.stop, self.policy = (
            connect,
            binding,
            guard,
            stop,
            policy,
        )

    def request(self, target, *, observed_at_ms, expires_at_ms):
        target = symbol(target)
        observed, expires = milliseconds(observed_at_ms), milliseconds(expires_at_ms)
        if observed >= expires:
            raise ValueError("TYPED_MARKET_REFRESH_SIGNAL_INVALID")
        if self.stop.is_set():
            return "STOPPED"
        if getattr(self.guard, "_args", None) != self.binding.guard_args:
            raise ValueError("TYPED_MARKET_REFRESH_BINDING_CHANGED")
        policy = self.policy
        with self.connect() as conn:
            # Hint creation must not consume the ordinary multi-second entry
            # lock budget or delay subsequent signals while a writer is busy.
            conn.execute("SET LOCAL lock_timeout='50ms'")
            conn.execute("SET LOCAL statement_timeout='250ms'")
            self.guard.require_transaction(
                conn, scope=self.binding.scope, operation="OPEN"
            )
            if self.stop.is_set():
                return "STOPPED"
            if not conn.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))", (_LOCK,)
            ).fetchone()[0]:
                return "BUSY"
            now = milliseconds(conn.execute(_CLOCK).fetchone()[0])
            if not observed <= now < expires:
                return "SIGNAL_NOT_CURRENT"
            existing = conn.execute(
                "SELECT expires_at_ms FROM v2_market_demands "
                "WHERE environment='SANDBOX' AND symbol=%s",
                (target,),
            ).fetchone()
            if existing is not None:
                if existing[0] > now:
                    return "ALREADY_REQUESTED"
                if now < existing[0] + policy.cooldown_ms:
                    return "COOLDOWN"
            active = conn.execute(
                "SELECT count(*) FROM (SELECT 1 FROM v2_market_demands "
                "WHERE environment='SANDBOX' AND expires_at_ms>%s LIMIT %s) active",
                (now, policy.max_active),
            ).fetchone()[0]
            if active >= policy.max_active:
                return "CAPACITY"
            # Recheck the real clock after the reads. No delayed request can
            # renew the source signal or obtain an unbounded demand lease.
            final_now = milliseconds(conn.execute(_CLOCK).fetchone()[0])
            if not now <= final_now < expires:
                return "SIGNAL_NOT_CURRENT"
            deadline = min(expires, final_now + policy.ttl_ms)
            if self.stop.is_set():
                return "STOPPED"
            written = conn.execute(
                "INSERT INTO v2_market_demands(environment,symbol,expires_at_ms) "
                "VALUES('SANDBOX',%s,%s) ON CONFLICT(environment,symbol) DO UPDATE "
                "SET expires_at_ms=EXCLUDED.expires_at_ms "
                "WHERE v2_market_demands.expires_at_ms<=%s RETURNING symbol",
                (target, deadline, final_now - policy.cooldown_ms),
            ).fetchone()
            if self.stop.is_set():
                # Never commit metadata after ownership cancellation.
                raise ValueError("TYPED_MARKET_REFRESH_STOPPED")
        return "REQUESTED" if written is not None else "ALREADY_REQUESTED"
