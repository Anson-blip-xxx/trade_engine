"""Durable, freshness-aware strategy scheduling; never dispatches an order.

Leases reduce duplicate pure evaluation, not guarantee exactly-once execution.
StrategyWorker's immutable decision and idempotent admission are the authority.
"""

import json
import re
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
from uuid import uuid4

from v2_core.ready_queue import (
    BOUNDED_TASKS_CTE,
    BOUNDED_TASKS_SOURCE,
    READY_COMPLETION_CHECK,
    READY_CTE,
    READY_SOURCE,
    bounded_claim_page,
    bounded_discovery_page,
    checkpoint_claim_live,
    claim_live_progress,
    queue_mode,
)

JEV_PENDING_RETRY = "JEV_RESULT_PENDING"
JEV_QUOTA_RETRY = "JEV_RECHECK_ADMISSION_BUDGET_UNAVAILABLE"
JEV_MARKET_REFRESH_RETRY = "JEV_MARKET_REFRESH_PENDING"
JEV_CONTINUATION_CODES = frozenset({JEV_PENDING_RETRY, JEV_QUOTA_RETRY})
JEV_PENDING_REASONS = frozenset({JEV_PENDING_RETRY, JEV_MARKET_REFRESH_RETRY})
JEV_RETRY_CODES = JEV_CONTINUATION_CODES | {JEV_MARKET_REFRESH_RETRY}
ADMISSION_READ_QUOTA_CODES = frozenset(
    {"ADMISSION_BUDGET_UNAVAILABLE", JEV_QUOTA_RETRY}
)
JEV_CONTINUATION_RETRY_SECONDS = 1

EXPECTED_ADMISSION_WAITS = frozenset(
    {
        "ACCOUNT_RISK_CAPACITY_UNAVAILABLE",
        "ADMISSION_BUDGET_UNAVAILABLE",
        JEV_QUOTA_RETRY,
        "EXISTING_SYMBOL_POSITION",
    }
)
EXPECTED_CONTEXT_WAITS = frozenset({"STALE_CONTEXT", "SIGNAL_EXPIRED_DURING_CONTEXT"})

# These are data-acquisition failures of the one candidate being assembled,
# not evidence that the account or execution dependencies are unsafe. Keep an
# explicit contract: neither name prefixes, arbitrary ValueErrors nor transport
# exceptions with matching text may grant this disposition. New validations
# must deliberately choose their failure scope instead of silently inheriting
# a broad "ignore market errors" rule.
CANDIDATE_CONTEXT_WAITS = {
    "SHORT_RATIO_MISSING": "SYMBOL_DATA_MISSING",
    "SHORT_RATIO_STALE": "SYMBOL_DATA_EXPIRED",
    "ENTRY_RESEARCH_CONTEXT_EXPIRED": "CANDIDATE_CONTEXT_EXPIRED",
    "ENTRY_STRUCTURE_CONTEXT_EXPIRED": "CANDIDATE_CONTEXT_EXPIRED",
}
TERMINAL_CONTEXT_FAILURES = frozenset({"SHORT_RATIO_MISSING", "SHORT_RATIO_STALE"})

# Explicit producer observations, not exception text or an execution permit.
# These labels occupy the task's existing latest-error field only; no per-scan
# history is added. They must never be used as retry/backoff or terminal proof.
TYPED_NO_SETUP_REASONS = frozenset(
    {
        "VOLATILITY_LIMIT",
        "VOLUME_UNCONFIRMED",
        "FLOW_UNCONFIRMED",
        "EXTENSION_LIMIT",
        "BREAKOUT_BUFFER_UNCONFIRMED",
        "STRUCTURE_UNCONFIRMED",
    }
)

# Fixed, identity-free diagnostics only. These counters never influence claim
# selection, backoff, receipts, admission or execution authorization.
CLAIM_COUNT_FIELDS = (
    "total",
    "first_live",
    "first_expired",
    "retry_live",
    "retry_expired",
    "freshness_unknown",
    "event_end",
    "event_non_end",
    "event_unknown",
    "previous_no_setup",
    "previous_stale",
    "previous_none",
    "previous_other",
    "previous_unknown",
)
_CLAIM_NO_SETUP_CODES = frozenset(
    f"TYPED_WAIT_NO_SETUP_{reason}" for reason in TYPED_NO_SETUP_REASONS
)


def _claim_wall_ms():
    """Independent diagnostic clock; never touch the worker/deadline clocks."""
    try:
        value = time.time_ns()
        return value // 1000000 if type(value) is int and value >= 0 else None
    except Exception:  # noqa: BLE001 - optional observations cannot block work
        return None


def _record_claim_counts(
    diagnostics, *, attempt, previous_error, snapshot, claim_started_ms, claim_ended_ms
):
    """Classify one acquired lease using its original facts and claim interval.

    Snapshot reads/consumption may finish after expiry. Their completion time
    must not reclassify a timely claim. A deadline crossing the SQL interval,
    future/malformed facts or a missing read remains explicitly unknown. This
    is not a global history quota: expired first attempts and retries are
    separate, and a reserved history lane can also contain live identities.
    """
    try:
        if type(diagnostics) is not dict:
            return
        existing = diagnostics.get("claim_counts")
        existing = existing if type(existing) is dict else {}
        counts = {
            key: value if type(value) is int and 0 <= value <= 1000 else 0
            for key in CLAIM_COUNT_FIELDS
            for value in (existing.get(key, 0),)
        }
        if counts["total"] >= 1000:
            diagnostics["claim_counts"] = counts
            return
        facts = snapshot if type(snapshot) is dict else {}
        observed, expiry = facts.get("observed_at"), facts.get("expires_at_ms")
        known_times = all(
            type(value) is int and 0 <= value <= 2**63 - 1
            for value in (observed, expiry, claim_started_ms, claim_ended_ms)
        )
        freshness = "freshness_unknown"
        if (
            type(attempt) is int
            and attempt >= 1
            and known_times
            and observed < expiry
            and claim_started_ms <= claim_ended_ms
        ):
            prefix = "first" if attempt == 1 else "retry"
            if expiry <= claim_started_ms:
                freshness = f"{prefix}_expired"
            elif observed <= claim_started_ms and expiry > claim_ended_ms:
                freshness = f"{prefix}_live"
        signal = facts.get("signal")
        event = "event_unknown"
        if type(signal) is str and 0 < len(signal) <= 64:
            event = "event_end" if signal == "EVENT_END" else "event_non_end"
        previous = "previous_unknown"
        if previous_error is None:
            previous = "previous_none"
        elif type(previous_error) is str and 0 < len(previous_error) <= 128:
            previous = (
                "previous_no_setup"
                if previous_error in _CLAIM_NO_SETUP_CODES
                else "previous_stale"
                if previous_error == "CANDLE_ARCHIVE_STALE"
                else "previous_other"
            )
        for key in ("total", freshness, event, previous):
            counts[key] = min(1000, counts[key] + 1)
        diagnostics["claim_counts"] = counts
    except Exception:  # noqa: BLE001,S110 - malformed diagnostics cannot affect trading
        pass


_TYPED_WAIT_REASONS = {
    "NO_SETUP": ("NO_SETUP", TYPED_NO_SETUP_REASONS),
    "POSITION_WAIT": (
        "POSITION_WAIT",
        frozenset({"STRATEGY_FACTS_EXISTING_POSITION"}),
    ),
    "UNKNOWN": (
        "DATA_MISSING",
        frozenset(
            {
                "STRUCTURE_WARMUP",
                "TAKER_FLOW_UNAVAILABLE",
                "VOLUME_BASELINE_UNAVAILABLE",
                "ZERO_ATR",
            }
        ),
    ),
    "NO_BUDGET": (
        "SIZING_REFUSED",
        frozenset(
            {
                "DEPLOYMENT_NOT_EVALUABLE",
                "REFERENCE_PRICE_DRIFT",
                "INVALID_STOP_TICK",
                "VENUE_PRICE_LIMIT",
                "STOP_DISTANCE_LIMIT",
                "PRICE_ENVELOPE_CROSSES_STOP",
                "NO_USABLE_BUDGET",
                "BELOW_VENUE_MINIMUM",
                "LEVERAGE_LIQUIDITY_LIMIT",
                "LEVERAGE_MARGIN_UNSAFE",
            }
        ),
    ),
}
_TYPED_PLAIN_WAITS = {
    "STRATEGY_PRODUCER_STOPPED": "CONTROL_WAIT",
    "STRATEGY_PRODUCER_NON_ENTRY_SIGNAL": "CONTROL_WAIT",
    "STRATEGY_PRODUCER_SIGNAL_NOT_CURRENT": "FACTS_EXPIRED",
    "STRATEGY_PRODUCER_DEPLOYMENT_DISABLED": "CONTROL_WAIT",
    "STRATEGY_PRODUCER_WAIT_CLOSED_MINUTE": "DATA_PENDING",
    "STRATEGY_PRODUCER_MARKET_STALE": "FACTS_EXPIRED",
    "STRATEGY_PRODUCER_FACTS_EXPIRED": "FACTS_EXPIRED",
    "STRATEGY_FROZEN_CANDIDATE_REQUIRED": "DATA_PENDING",
    "STRATEGY_CANDIDATE_NOT_YET_CURRENT": "DATA_PENDING",
}


def typed_candidate_wait(outcome):
    """Bounded typed observation vocabulary; never sanitize an exception to OK."""
    if (
        type(outcome) is not dict
        or outcome.get("status") != "DEFERRED"
        or outcome.get("execution_authorized") is not False
    ):
        return None
    reason, observation = outcome.get("reason"), outcome.get("observation")
    category = None
    if type(observation) is str and observation in _TYPED_WAIT_REASONS:
        candidate_category, reasons = _TYPED_WAIT_REASONS[observation]
        if type(reason) is str and reason in reasons:
            category = candidate_category
    elif observation is None and type(reason) is str:
        category = _TYPED_PLAIN_WAITS.get(reason)
        observation = "WAIT"
    if category is None:
        reason, observation, category = "UNCLASSIFIED", "UNKNOWN", "UNCLASSIFIED"
    return {
        "stage": "CANDIDATE",
        "observation": observation,
        "category": category,
        "reason": reason,
        "task_code": f"TYPED_WAIT_{observation}_{reason}",
    }


def candidate_wait_reason(exc, *, stage):
    """Classify a known pre-consumption wait, never authorize an order.

    Existing admission capacity waits keep their historical contract. New
    symbol/research failures require the precise exception type currently
    raised by their validators and may only occur while gathering context.
    Scope, timestamp-shape, authentication, accounting and persistence errors
    intentionally do not belong to this contract.
    """
    if not isinstance(exc, ValueError):
        return None
    code = diagnostic_code(exc)
    if code in EXPECTED_ADMISSION_WAITS:
        return "ADMISSION_CAPACITY_WAIT"
    if stage != "CONTEXT":
        return None
    if code in EXPECTED_CONTEXT_WAITS:
        return "CANDIDATE_CONTEXT_EXPIRED"
    return CANDIDATE_CONTEXT_WAITS.get(code) if type(exc) is ValueError else None


def diagnostic_code(exc):
    detail = str(exc)
    if re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", detail):
        return detail
    return type(exc).__name__


def drain_requested(check):
    value = False if check is None else check()
    if type(value) is not bool:
        raise TypeError("stop check must return bool")
    return value


class _DrainAttempt(Exception):
    """Cooperative yield before business evaluation, never an exchange cancel."""


class _TerminalJevVeto(Exception):
    """Internal control flow to ACK after a negative check or bounded yield."""


class StrategyScheduler:
    def __init__(
        self,
        worker,
        *,
        context_provider,
        context_required=None,
        priority_events=(),
        actionable_events=None,
        monotonic=time.monotonic,
        context_failure_attempts=2,
        typed_candidate_diagnostics=False,
        market_retry_every=0,
        history_recovery_every=5,
    ):
        context_required = (
            (lambda _: True) if context_required is None else context_required
        )
        if not callable(context_provider) or not callable(context_required):
            raise TypeError("explicit read-only context policy required")
        self.worker, self.context_provider, self.context_required = (
            worker,
            context_provider,
            context_required,
        )
        self._connect = worker._connect
        if not isinstance(priority_events, tuple) or any(
            not isinstance(v, str) or not v for v in priority_events
        ):
            raise ValueError("explicit priority event types required")
        self.priority_events, self.monotonic = priority_events, monotonic
        if actionable_events is not None and (
            not isinstance(actionable_events, tuple)
            or not actionable_events
            or any(
                not isinstance(value, str) or not value for value in actionable_events
            )
        ):
            raise ValueError("explicit actionable event contract required")
        self.actionable_events = actionable_events
        if type(typed_candidate_diagnostics) is not bool or (
            typed_candidate_diagnostics
            and (
                getattr(worker, "requires_audited_expiry", False) is not True
                or actionable_events is not None
            )
        ):
            # error_code is part of the optional actionable-events filter. The
            # typed producer lane has no such filter; never add metadata where
            # its presence could change legacy selection/recovery behavior.
            raise ValueError("TYPED_DIAGNOSTICS_UNFILTERED_TYPED_WORKER_REQUIRED")
        self.typed_candidate_diagnostics = typed_candidate_diagnostics
        if type(market_retry_every) is not int or (
            market_retry_every != 0 and not 3 <= market_retry_every <= 20
        ):
            raise ValueError("BOUNDED_MARKET_RETRY_SHARE_REQUIRED")
        self.market_retry_every = market_retry_every
        if (
            type(history_recovery_every) is not int
            or not 5 <= history_recovery_every <= 20
        ):
            raise ValueError("BOUNDED_HISTORY_RECOVERY_SHARE_REQUIRED")
        # The original cadence remains the default. Typed source composition
        # may reserve a smaller, explicit recovery share under measured fresh
        # demand; this changes scheduling only, never leases or admission.
        self.history_recovery_every = history_recovery_every
        if (
            type(context_failure_attempts) is not int
            or not 2 <= context_failure_attempts <= 20
        ):
            raise ValueError("bounded candidate context attempts required")
        self.context_failure_attempts = context_failure_attempts
        self.last_run_diagnostics = {}
        self._last_reconcile_ms = None
        self._last_expiry_reconcile_ms = None
        # Non-authoritative bounded anti-entropy progress. Each independent
        # sweep wraps to the beginning, so late commits and released leases
        # behind a cursor are revisited. Restarting safely repeats old pages.
        self._expiry_history_cursor = None
        self._discovery_history_cursor = None
        self._expiry_history_sweeps = 0
        self._discovery_history_sweeps = 0

    def _history_page(self, conn, *, cursor, size):
        """Limit raw inbox work before any receipt/task anti-join.

        The existing unique (source,environment,request_key) index supports
        this seek. A page is not a high-water admission/discovery boundary.
        """
        after = "AND request_key>%s" if cursor is not None else ""
        return conn.execute(
            f"""SELECT signal_id,request_key FROM v2_inbound_signals
            WHERE source=%s AND environment=%s {after}
            ORDER BY request_key LIMIT %s""",
            (
                self.worker.source,
                self.worker.scope.environment,
                *((cursor,) if cursor is not None else ()),
                size,
            ),
        ).fetchall()

    @staticmethod
    def _history_bounds(size):
        if size is not None and (type(size) is not int or not 1 <= size <= 10000):
            raise ValueError("HISTORY_PAGE_SIZE_INVALID")

    @staticmethod
    def _history_progress(page, size, started):
        complete = len(page) < size
        cursor = None if complete else page[-1][1]
        return cursor, {
            "history_scanned": len(page),
            "history_page_size": size,
            "history_sweep_complete": complete,
            "history_cursor_present": cursor is not None,
            "history_elapsed_ms": round((time.perf_counter() - started) * 1000),
        }

    @staticmethod
    def _history_budget(conn, started, budget_ms):
        if budget_ms is None:
            return
        remaining = budget_ms - int((time.perf_counter() - started) * 1000)
        if remaining <= 0:
            raise TimeoutError("HISTORY_PAGE_BUDGET_EXHAUSTED")
        conn.execute(
            "SELECT set_config('statement_timeout',%s,true), "
            "set_config('lock_timeout',%s,true)",
            (f"{remaining}ms", f"{min(remaining, 250)}ms"),
        )

    @contextmanager
    def _history_attempt(self, component, started, budget_ms, page_size):
        """Safe phase evidence; never changes exceptions or transaction scope.

        Connection/setup time counts against the existing page budget, but is
        not evidence that fewer rows would help. Only fixed labels and bounded
        numeric metrics leave this helper; SQL, cursor values and exception
        messages do not.
        """
        if component is None:
            yield lambda _phase, **_metrics: None
            return
        report = self.last_history_diagnostics = {
            "version": 1,
            "component": component,
            "status": "RUNNING",
            "phase": "CONNECT_SETUP",
            "budget_ms": budget_ms,
            "page_size": page_size,
            "scanned": 0,
            "cursor_advanced": False,
            "commit_confirmed": False,
        }
        phase_started = started

        def phase(name, **metrics):
            nonlocal phase_started
            phase_started = time.perf_counter()
            report.update(phase=name, **metrics)
            if name == "PAGE_READ":
                report["setup_elapsed_ms"] = max(
                    0, round((phase_started - started) * 1000)
                )

        try:
            yield phase
        except Exception:
            report["status"] = "FAILED"
            raise
        else:
            report.update(status="COMPLETE", phase="COMPLETE", commit_confirmed=True)
        finally:
            finished = time.perf_counter()
            report["elapsed_ms"] = max(0, round((finished - started) * 1000))
            report["phase_elapsed_ms"] = max(
                0, round((finished - phase_started) * 1000)
            )

    @staticmethod
    @contextmanager
    def _claim_attempt(diagnostics, enabled):
        try:
            yield
        except Exception as exc:
            if enabled:
                known = {
                    "QueryCanceled",
                    "LockNotAvailable",
                    "DeadlockDetected",
                    "SerializationFailure",
                    "UndefinedTable",
                    "InsufficientPrivilege",
                }
                name = type(exc).__name__
                failure = {
                    "component": "typed-entry-claim",
                    "stage": "CLAIM",
                    "error_code": name if name in known else "CLAIM_UNAVAILABLE",
                }
                state = getattr(exc, "sqlstate", None)
                if type(state) is str and re.fullmatch(r"[A-Z0-9]{5}", state):
                    failure["sqlstate"] = state
                diagnostics["failures"].append(failure)
                try:
                    print(json.dumps(failure, separators=(",", ":")), flush=True)
                except Exception:  # noqa: BLE001,S110 - preserve the real claim failure
                    pass
            raise

    def _review_pending_once(
        self,
        outcome,
        *,
        signal_id,
        snapshot,
        token,
        deadline,
        stop_requested,
        diagnostics,
        metrics,
    ):
        """One bounded same-lease wake + fresh admission, never a new task."""
        worker = self.worker
        wait = getattr(getattr(worker, "entry_filter", None), "wait_pending", None)
        if (
            outcome.get("status") != "DEFERRED"
            or outcome.get("reason") != "JEV_RESULT_PENDING"
            or not callable(wait)
        ):
            return outcome

        from psycopg.errors import LockNotAvailable, QueryCanceled

        review = {"signal_id": signal_id, "rechecked": False, "woke": False}
        diagnostics.setdefault("jev_same_cycle", []).append(review)

        def remaining(phase):
            if drain_requested(stop_requested):
                raise _DrainAttempt()
            budget = (
                2000 if deadline is None else int((deadline - self.monotonic()) * 1000)
            )
            if budget <= 0:
                return 0
            try:
                # This connection only obtains an optional same-cycle wake
                # hint. A timed-out read cannot prove lease ownership and must
                # never authorize another consume. The original pending result
                # retains its bounded durable retry; no deadline is extended.
                with self._connect() as conn:
                    conn.execute("SET TRANSACTION READ ONLY")
                    conn.execute("SET LOCAL lock_timeout='50ms'")
                    conn.execute("SET LOCAL statement_timeout='100ms'")
                    row = conn.execute(
                        """SELECT greatest(0,extract(epoch FROM (lease_until-clock_timestamp()))*1000)::bigint
                        FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s
                        AND lease_token=%s AND completed_at IS NULL""",
                        (worker.scope.consumer, signal_id, token),
                    ).fetchone()
            except (QueryCanceled, LockNotAvailable) as exc:
                # Deliberately scoped to this read-only transaction, not the
                # model wait, context acquisition, consume or scheduling ACK.
                review.update(
                    reason="JEV_LEASE_CHECK_TIMEOUT",
                    lease_check_error=type(exc).__name__,
                    lease_check_phase=phase,
                    execution_authorized=False,
                )
                metrics["jev_lease_read_timeout_count"] = (
                    metrics.get("jev_lease_read_timeout_count", 0) + 1
                )
                if drain_requested(stop_requested):
                    raise _DrainAttempt() from exc
                return 0
            if drain_requested(stop_requested):
                raise _DrainAttempt()
            if deadline is not None:
                budget = min(budget, int((deadline - self.monotonic()) * 1000))
            return max(0, min(2000, budget, row[0] if row is not None else 0))

        budget = remaining("BEFORE_WAIT")
        if budget <= 0:
            review.setdefault("reason", "SCHEDULER_OR_LEASE_BUDGET")
            return outcome
        diagnostics["stage"] = "JEV_WAIT"
        started = time.perf_counter()
        woke = wait(
            signal_id=signal_id,
            consumer=worker.scope.consumer,
            max_wait_ms=budget,
            stop_requested=lambda: (
                drain_requested(stop_requested)
                or (deadline is not None and self.monotonic() >= deadline)
            ),
        )
        elapsed = (time.perf_counter() - started) * 1000
        metrics["jev_wait_ms"] = metrics.get("jev_wait_ms", 0) + elapsed
        review["wait_ms"], review["woke"] = round(elapsed), woke is True
        if drain_requested(stop_requested):
            raise _DrainAttempt()
        if woke is not True or remaining("AFTER_WAIT") <= 0:
            review.setdefault("reason", "NO_TIMELY_RESULT_OR_LEASE")
            return outcome
        reject = getattr(worker, "reject_completed_jev", None)
        negative = reject(signal_id, lease_token=token) if callable(reject) else None
        if negative is not None:
            review["terminal_veto_without_account_recheck"] = True
            return negative
        if remaining("AFTER_NEGATIVE_CHECK") <= 0:
            review.setdefault("reason", "BUDGET_EXPIRED_DURING_NEGATIVE_CHECK")
            return outcome
        # No old balance/context is reused. Normal admission transport quotas
        # still apply; a local quota miss is DEFERRED, never management credit.
        diagnostics["stage"] = "CONTEXT"
        context_started = time.perf_counter()
        fresh = (
            self.context_provider(deepcopy(snapshot))
            if worker.runtime._now() < snapshot["expires_at_ms"]
            else {}
        )
        metrics["jev_recheck_context_ms"] = (
            metrics.get("jev_recheck_context_ms", 0)
            + (time.perf_counter() - context_started) * 1000
        )
        if remaining("AFTER_CONTEXT") <= 0:
            review.setdefault("reason", "BUDGET_EXPIRED_DURING_FRESH_CONTEXT")
            return outcome
        diagnostics["stage"] = "CONSUME"
        review["rechecked"] = True
        metrics["jev_recheck_count"] = metrics.get("jev_recheck_count", 0) + 1
        return worker.consume(signal_id, context=fresh)

    def expire_pending(
        self,
        *,
        limit=1000,
        reconcile_seconds=None,
        hot_only=False,
        budget_ms=None,
        history_page_size=None,
    ):
        """Retire never-decided expired signals in one bounded transaction.

        The original inbox and immutable receipt remain the audit. Signal locks
        serialize with StrategyWorker's first-decision commit. Recheck after
        acquiring locks so a concurrent committed decision is never discarded.
        Existing decisions/intents and active leases keep their recovery path.
        """
        if getattr(self.worker, "requires_audited_expiry", False):
            # Typed candidates have a separately frozen plan and decision proof.
            # The legacy bulk shortcut cannot see that record and must not
            # create a bare expiry receipt that bypasses its atomic resolution.
            raise ValueError("TYPED_ENTRY_AUDITED_EXPIRY_REQUIRED")
        if type(limit) is not int or not 1 <= limit <= 5000:
            raise ValueError("bounded expiry batch required")
        self._history_bounds(history_page_size)
        if history_page_size is not None and hot_only:
            raise ValueError("HISTORY_PAGE_REQUIRES_COLD_EXPIRY")
        if budget_ms is not None and (
            type(budget_ms) is not int or not 1 <= budget_ms <= 5000
        ):
            raise ValueError("EXPIRY_QUERY_BUDGET_INVALID")
        if type(hot_only) is not bool or (hot_only and reconcile_seconds is None):
            raise ValueError("hot expiry requires an explicit reconciliation window")
        if reconcile_seconds is not None and (
            type(reconcile_seconds) is not int or not 1 <= reconcile_seconds <= 3600
        ):
            raise ValueError("bounded expiry reconciliation cadence required")
        started = time.perf_counter()
        worker, consumer, now = (
            self.worker,
            self.worker.scope.consumer,
            self.worker.runtime._now(),
        )
        # An intent belongs to one account/strategy consumer. Another account
        # or the opposite directional consumer must not pin this consumer's
        # expired input forever merely because the shared signal_id matches.
        intent_scope = tuple(asdict(worker.scope).values())
        reconcile = (
            reconcile_seconds is None
            or self._last_expiry_reconcile_ms is None
            or not 0 <= now - self._last_expiry_reconcile_ms < reconcile_seconds * 1000
        )
        paged = history_page_size is not None
        reconcile = (reconcile or paged) and not hot_only
        recent = "" if reconcile else "AND (s.snapshot->>'expires_at_ms')::bigint>%s"
        receipt_probe = "" if reconcile and not paged else "OFFSET 0"
        page_size = min(history_page_size, limit) if paged else None
        history_metrics = None

        def complete(count, candidates):
            if reconcile:
                # A full batch may mean an old backlog; drain again next cycle
                # rather than parking it behind the reconciliation interval.
                self._last_expiry_reconcile_ms = (
                    now
                    if (
                        history_metrics["history_sweep_complete"]
                        if paged
                        else candidates < limit
                    )
                    else None
                )
            self.last_expiry_metrics = {
                "full_reconciliation": reconcile,
                "reconciled_at_ms": self._last_expiry_reconcile_ms,
                "candidates": candidates,
                "expired": count,
                "elapsed_ms": round((time.perf_counter() - started) * 1000),
            }
            if history_metrics is not None:
                self.last_expiry_metrics.update(history_metrics)
            return count

        with (
            self._history_attempt(
                "cold_expiry" if paged else None, started, budget_ms, page_size
            ) as history_phase,
            self._connect() as conn,
        ):
            if budget_ms is not None:
                conn.execute(
                    "SELECT set_config('statement_timeout',%s,true), "
                    "set_config('lock_timeout',%s,true)",
                    (f"{budget_ms}ms", f"{min(budget_ms, 250)}ms"),
                )
            conn.execute("SET LOCAL jit=off")
            if paged:
                self._history_budget(conn, started, budget_ms)
                history_phase("PAGE_READ")
            page = (
                self._history_page(
                    conn, cursor=self._expiry_history_cursor, size=page_size
                )
                if paged
                else None
            )
            if paged:
                self._history_budget(conn, started, budget_ms)
                history_phase("ELIGIBILITY", scanned=len(page))
                pending = """SELECT p.signal_id FROM unnest(%s::uuid[]) p(signal_id)
                    WHERE NOT EXISTS (SELECT 1 FROM v2_signal_receipts r
                        WHERE r.consumer=%s AND r.signal_id=p.signal_id OFFSET 0)"""
                pending_args = ([row[0] for row in page], consumer)
            else:
                pending = f"""SELECT s.signal_id FROM v2_inbound_signals s
                    WHERE s.source=%s AND s.environment=%s
                    AND (s.snapshot->>'expires_at_ms')::bigint<=%s
                    {recent}
                    AND NOT EXISTS (SELECT 1 FROM v2_signal_receipts r
                        WHERE r.consumer=%s AND r.signal_id=s.signal_id {receipt_probe})"""
                pending_args = (
                    worker.source,
                    worker.scope.environment,
                    now,
                    *((now - reconcile_seconds * 1000,) if not reconcile else ()),
                    consumer,
                )
            snapshot_column = ",i.snapshot" if paged else ""
            expiry_filter = (
                "(s.snapshot->>'expires_at_ms')::bigint<=%s AND " if paged else ""
            )
            # IDs first: avoid re-hashing historical wide snapshots after the
            # anti-join. Hot sweeps use the expiry index; full sweeps preserve
            # late commits and older lease releases without a high-water cursor.
            rows = conn.execute(
                f"""WITH pending AS MATERIALIZED (
                {pending})
                SELECT s.signal_id FROM pending p
                CROSS JOIN LATERAL (
                    SELECT i.signal_id,i.received_at{snapshot_column} FROM v2_inbound_signals i
                    WHERE i.signal_id=p.signal_id OFFSET 0) s
                WHERE {expiry_filter}NOT EXISTS (SELECT 1 FROM v2_strategy_decisions d
                    WHERE d.consumer=%s AND d.signal_id=s.signal_id OFFSET 0)
                AND NOT EXISTS (SELECT 1 FROM v2_trade_intents i
                    WHERE i.signal_id=s.signal_id
                    AND (i.exchange,i.account_id,i.environment,i.product,i.producer)=(%s,%s,%s,%s,%s) OFFSET 0)
                AND NOT EXISTS (SELECT 1 FROM v2_strategy_tasks t
                    WHERE t.consumer=%s AND t.signal_id=s.signal_id
                    AND t.lease_until>=statement_timestamp() OFFSET 0)
                ORDER BY s.received_at,s.signal_id LIMIT %s FOR UPDATE OF s SKIP LOCKED""",
                (
                    *pending_args,
                    *((now,) if paged else ()),
                    consumer,
                    *intent_scope,
                    consumer,
                    limit,
                ),
            ).fetchall()
            # The broad discovery query uses a stable statement-time boundary:
            # clock_timestamp() is volatile and forces a correlated task lookup
            # for every historical signal, even ones already receipted. A lease
            # expiring during discovery is conservatively left for next time.
            # Recheck live leases below after locking each candidate signal, so
            # a lease renewed/acquired during discovery is never overwritten.
            if paged and rows:
                self._history_budget(conn, started, budget_ms)
                history_phase("RECEIPT_WRITE")
            expired = (
                conn.execute(
                    """INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason)
                SELECT %s,s.signal_id,'EXPIRED','signal expired before scheduling'
                FROM v2_inbound_signals s WHERE s.signal_id=ANY(%s::uuid[])
                AND NOT EXISTS (SELECT 1 FROM v2_strategy_decisions d
                    WHERE d.consumer=%s AND d.signal_id=s.signal_id)
                AND NOT EXISTS (SELECT 1 FROM v2_trade_intents i
                    WHERE i.signal_id=s.signal_id
                    AND (i.exchange,i.account_id,i.environment,i.product,i.producer)=(%s,%s,%s,%s,%s))
                AND NOT EXISTS (SELECT 1 FROM v2_strategy_tasks t
                    WHERE t.consumer=%s AND t.signal_id=s.signal_id
                    AND t.lease_until>=clock_timestamp())
                ON CONFLICT DO NOTHING RETURNING signal_id""",
                    (
                        consumer,
                        [row[0] for row in rows],
                        consumer,
                        *intent_scope,
                        consumer,
                    ),
                ).fetchall()
                if rows
                else []
            )
            if expired:
                if paged:
                    self._history_budget(conn, started, budget_ms)
                    history_phase("TASK_WRITE")
                conn.execute(
                    """INSERT INTO v2_strategy_tasks(consumer,signal_id,completed_at)
                    SELECT %s,unnest(%s::uuid[]),clock_timestamp()
                    ON CONFLICT(consumer,signal_id) DO UPDATE SET
                        completed_at=EXCLUDED.completed_at,error_code=NULL""",
                    (consumer, [row[0] for row in expired]),
                )
            if paged:
                history_phase("COMMIT")
        # A failed statement or commit must retry the same page. Never advance
        # inside the transaction, including pages containing no eligible rows.
        if paged:
            self._expiry_history_cursor, history_metrics = self._history_progress(
                page, page_size, started
            )
            self.last_history_diagnostics["cursor_advanced"] = True
            self._expiry_history_sweeps += int(
                history_metrics["history_sweep_complete"]
            )
            history_metrics["history_sweeps"] = self._expiry_history_sweeps
            history_metrics["history_page"] = {
                key.removeprefix("history_"): value
                for key, value in history_metrics.items()
            }
        return complete(len(expired), len(rows))

    def progress(self):
        """Return an atomic source-to-consumer catch-up snapshot."""
        worker, consumer = self.worker, self.worker.scope.consumer
        with self._connect() as conn:
            row = conn.execute(
                """WITH scoped_signals AS (
                    SELECT signal_id FROM v2_inbound_signals
                    WHERE source=%s AND environment=%s),
                totals AS (
                    SELECT count(*) AS source_signals,
                    count(t.signal_id) AS scheduled,
                    count(t.signal_id) FILTER (WHERE t.completed_at IS NOT NULL) AS completed,
                    count(t.signal_id) FILTER (WHERE t.completed_at IS NULL) AS incomplete
                    FROM scoped_signals s LEFT JOIN v2_strategy_tasks t
                    ON t.consumer=%s AND t.signal_id=s.signal_id)
                SELECT source_signals,scheduled,completed,incomplete,
                source_signals-scheduled AS undiscovered FROM totals""",
                (worker.source, worker.scope.environment, consumer),
            ).fetchone()
        source, scheduled, completed, incomplete, undiscovered = map(int, row)
        return {
            "source_signals": source,
            "scheduled": scheduled,
            "completed": completed,
            "incomplete": incomplete,
            "undiscovered": undiscovered,
            "caught_up": undiscovered == 0 and incomplete == 0,
        }

    def demand(self, *, budget_ms=1000, limit=1000):
        """Capped live actionable backlog; advisory only, never admission proof.

        No historical totals and no received-at cursor. Backoff, live leases and
        already receipted inputs cannot inflate a consumer's evaluation share.
        The count stops at the caller's useful weight cap. Query/lock waits have
        their own short limits; the pipeline may fall back when they expire.
        Recovery still gets a nonzero budget even without live signal demand.
        """
        if type(budget_ms) is not int or not 1 <= budget_ms <= 5000:
            raise ValueError("DEMAND_QUERY_BUDGET_INVALID")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("DEMAND_QUERY_LIMIT_INVALID")
        worker, consumer = self.worker, self.worker.scope.consumer
        with self._connect() as conn:
            conn.execute(
                "SELECT set_config('statement_timeout',%s,true), "
                "set_config('lock_timeout',%s,true)",
                (f"{budget_ms}ms", f"{min(budget_ms, 250)}ms"),
            )
            conn.execute("SET LOCAL jit=off")
            return conn.execute(
                """SELECT count(*) FROM (
                SELECT 1 FROM v2_inbound_signals s
                WHERE s.source=%s AND s.environment=%s
                AND (s.snapshot->>'expires_at_ms')::bigint>%s
                AND (s.snapshot->>'observed_at')::bigint<=%s
                AND s.snapshot->>'signal'=ANY(%s::text[])
                AND NOT EXISTS (SELECT 1 FROM v2_signal_receipts r
                    WHERE r.consumer=%s AND r.signal_id=s.signal_id OFFSET 0)
                AND NOT EXISTS (SELECT 1 FROM v2_strategy_tasks t
                    WHERE t.consumer=%s AND t.signal_id=s.signal_id
                    AND (t.completed_at IS NOT NULL OR t.next_attempt_at>statement_timestamp()
                        OR t.lease_until>=statement_timestamp()) OFFSET 0)
                LIMIT %s) live_demand""",
                (
                    worker.source,
                    worker.scope.environment,
                    worker.runtime._now(),
                    worker.runtime._now(),
                    list(self.priority_events),
                    consumer,
                    consumer,
                    limit,
                ),
            ).fetchone()[0]

    def _insert_discovered(self, conn, *, pending, pending_args, now, limit):
        """Insert a complete bounded page in the caller's cursor transaction."""
        consumer = self.worker.scope.consumer
        conn.execute(
            f"""WITH undiscovered AS MATERIALIZED (
            {pending})
            INSERT INTO v2_strategy_tasks(consumer,signal_id)
            SELECT %s,s.signal_id FROM undiscovered p
            CROSS JOIN LATERAL (
                SELECT i.signal_id,i.snapshot,i.received_at FROM v2_inbound_signals i
                WHERE i.signal_id=p.signal_id OFFSET 0) s
            ORDER BY CASE
                WHEN (SELECT d.signal_id FROM v2_strategy_decisions d
                    WHERE d.consumer=%s AND d.signal_id>=s.signal_id
                    ORDER BY d.signal_id LIMIT 1)=s.signal_id THEN 0
                WHEN (s.snapshot->>'observed_at')::bigint<=%s
                    AND (s.snapshot->>'expires_at_ms')::bigint>%s THEN 1
                ELSE 2 END,
                CASE WHEN s.snapshot->>'signal'=ANY(%s::text[]) THEN 0 ELSE 1 END,
                (s.snapshot->>'expires_at_ms')::bigint,s.received_at,s.signal_id
            LIMIT %s ON CONFLICT DO NOTHING""",
            (
                *pending_args,
                consumer,
                consumer,
                now,
                now,
                list(self.priority_events),
                limit,
            ),
        )

    def _discover_hot(self, conn, *, now):
        """Bounded rotation/head, plus opt-in arrival head; atomic with inserts."""
        worker = self.worker
        arrival_diagnostics = {}
        page = bounded_discovery_page(
            conn,
            consumer=worker.scope.consumer,
            source=worker.source,
            environment=worker.scope.environment,
            now=now,
            include_recent=getattr(self, "live_task_hints", False) is True,
            diagnostics=arrival_diagnostics,
        )
        self.last_run_diagnostics.update(arrival_diagnostics)
        self._insert_discovered(
            conn,
            pending="""SELECT p.signal_id FROM unnest(%s::uuid[]) p(signal_id)
                WHERE (SELECT t.signal_id FROM v2_strategy_tasks t
                    WHERE t.consumer=%s AND t.signal_id>=p.signal_id
                    ORDER BY t.signal_id LIMIT 1) IS DISTINCT FROM p.signal_id""",
            pending_args=(page, worker.scope.consumer),
            now=now,
            limit=len(page),
        )
        return len(page)

    def run_once(
        self,
        limit=100,
        *,
        interval_seconds=5,
        lease_seconds=300,
        budget_ms=None,
        stop_on_prepared=False,
        reconcile_seconds=60,
        stop_requested=None,
        hot_only=False,
        discover_only=False,
        history_page_size=None,
    ):
        if stop_requested is not None and not callable(stop_requested):
            raise TypeError("callable stop check required")
        if type(hot_only) is not bool or type(discover_only) is not bool:
            raise ValueError("explicit discovery mode required")
        self._history_bounds(history_page_size)
        if history_page_size is not None and (hot_only or not discover_only):
            raise ValueError("HISTORY_PAGE_REQUIRES_COLD_DISCOVERY")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid strategy batch limit")
        if any(
            type(v) is not int or not 1 <= v <= 3600
            for v in (interval_seconds, lease_seconds)
        ):
            raise ValueError("bounded strategy cadence and lease required")
        if budget_ms is not None and (
            type(budget_ms) is not int or not 1 <= budget_ms <= 60000
        ):
            raise ValueError("bounded strategy time budget required")
        if type(stop_on_prepared) is not bool:
            raise ValueError("explicit prepared-order yield required")
        if type(reconcile_seconds) is not int or not 1 <= reconcile_seconds <= 3600:
            raise ValueError("bounded discovery reconciliation cadence required")
        # Diagnostics use a separate clock, never alter the scheduling deadline.
        started = time.perf_counter()
        metrics = dict.fromkeys(
            ("discovery_ms", "claim_ms", "context_ms", "consume_ms", "ack_ms"), 0.0
        )
        self.last_run_metrics = metrics
        diagnostics = self.last_run_diagnostics = {"failures": [], "stage": "DISCOVERY"}
        if drain_requested(stop_requested):
            self.last_run_metrics = {
                **dict.fromkeys(metrics, 0),
                "processed": 0,
                "elapsed_ms": 0,
            }
            diagnostics.update(stage="COMPLETE", stop_reason="STOP_REQUESTED")
            return {}
        deadline = None if budget_ms is None else self.monotonic() + budget_ms / 1000
        worker, consumer = self.worker, self.worker.scope.consumer
        now = worker.runtime._now()
        bounded_claims = getattr(self, "bounded_claims", False) is True
        bounded_hot_discovery = bounded_claims and hot_only
        # Hot discovery is indexed by expiry, never by a received-at cursor.
        # Thus late commits of still-valid signals are found every cycle. Full
        # anti-entropy remains necessary for old decisions and expired audits;
        # its cadence bounds that work without scanning history on every pass.
        reconcile = self._last_reconcile_ms is None or not (
            0 <= now - self._last_reconcile_ms < reconcile_seconds * 1000
        )
        paged = history_page_size is not None
        reconcile = (reconcile or paged) and not hot_only
        live_filter = (
            "" if reconcile else "AND (s.snapshot->>'expires_at_ms')::bigint>%s"
        )
        # Prevent a hot, tiny input set being expanded into a full historical
        # task hash join by cardinality estimates. Cold anti-entropy may hash.
        task_probe = "" if reconcile and not paged else "OFFSET 0"
        page_size = min(history_page_size, limit) if paged else None
        # No high-water mark: late commits and previously admitted-but-unprepared
        # intents remain discoverable. Previously scheduled tasks never starve
        # discovery of later signals, including when earlier tasks are failing.
        with (
            self._history_attempt(
                "discovery" if paged else None, started, budget_ms, page_size
            ) as history_phase,
            self._connect() as conn,
        ):
            conn.execute("SET LOCAL jit=off")
            if paged:
                self._history_budget(conn, started, budget_ms)
                history_phase("PAGE_READ")
            page = (
                self._history_page(
                    conn, cursor=self._discovery_history_cursor, size=page_size
                )
                if paged
                else None
            )
            if bounded_hot_discovery:
                diagnostics["hot_discovery_scanned"] = self._discover_hot(conn, now=now)
                metrics.update(
                    hot_discovery_rounds=1,
                    hot_discovery_scanned=diagnostics["hot_discovery_scanned"],
                )
            elif paged:
                self._history_budget(conn, started, budget_ms)
                history_phase("DISCOVERY_WRITE", scanned=len(page))
                pending = """SELECT p.signal_id FROM unnest(%s::uuid[]) p(signal_id)
                    WHERE NOT EXISTS (SELECT 1 FROM v2_strategy_tasks t
                        WHERE t.consumer=%s AND t.signal_id=p.signal_id OFFSET 0)"""
                pending_args = ([row[0] for row in page], consumer)
            else:
                pending = f"""SELECT s.signal_id FROM v2_inbound_signals s
                    WHERE s.source=%s AND s.environment=%s
                    {live_filter}
                    AND NOT EXISTS (SELECT 1 FROM v2_strategy_tasks t
                        WHERE t.consumer=%s AND t.signal_id=s.signal_id {task_probe})"""
                pending_args = (
                    worker.source,
                    worker.scope.environment,
                    *((now,) if not reconcile else ()),
                    consumer,
                )
            if not bounded_hot_discovery:
                self._insert_discovered(
                    conn,
                    pending=pending,
                    pending_args=pending_args,
                    now=now,
                    limit=limit,
                )
            if paged:
                history_phase("COMMIT")
        history_metrics = None
        if paged:
            self._discovery_history_cursor, history_metrics = self._history_progress(
                page, page_size, started
            )
            self.last_history_diagnostics["cursor_advanced"] = True
            self._discovery_history_sweeps += int(
                history_metrics["history_sweep_complete"]
            )
            history_metrics["history_sweeps"] = self._discovery_history_sweeps
            history_metrics["history_page"] = {
                key.removeprefix("history_"): value
                for key, value in history_metrics.items()
            }
            self._last_reconcile_ms = (
                now if history_metrics["history_sweep_complete"] else None
            )
        elif reconcile:
            self._last_reconcile_ms = now
        results = {}
        metrics["discovery_ms"] = (time.perf_counter() - started) * 1000
        if discover_only:
            # Dedicated housekeeping: never claim, evaluate or admit an intent.
            if history_metrics is not None:
                self.last_run_metrics = {
                    key: round(value) for key, value in metrics.items()
                }
                self.last_run_metrics.update(history_metrics)
                diagnostics.update(
                    stage="COMPLETE", stop_reason="HISTORY_PAGE_COMPLETE"
                )
            return results
        mode, mode_reason = queue_mode(self._connect)
        diagnostics["queue_source"] = {"mode": mode, "reason": mode_reason}
        ready_cte = (
            BOUNDED_TASKS_CTE
            if bounded_claims
            else (READY_CTE if mode == "READY" else "")
        )
        task_source = (
            BOUNDED_TASKS_SOURCE
            if bounded_claims
            else (READY_SOURCE if mode == "READY" else "v2_strategy_tasks t")
        )
        completion_check = (
            READY_COMPLETION_CHECK
            if mode == "READY" and not bounded_claims
            else "t.completed_at IS NULL"
        )
        claim_page = None
        live_scan_after = None
        claim_page_reads = 0
        hot_discovery_rounds = int(bounded_hot_discovery)
        last_hot_discovery = self.monotonic() if bounded_hot_discovery else None
        if bounded_hot_discovery:
            diagnostics["hot_discovery_rounds"] = hot_discovery_rounds
        # Reuse physical identities within a batch; each claim still reads and
        # locks the canonical task anew. At most four windows may be inspected,
        # even when every row is leased, already complete or belongs elsewhere.
        for _ in range(limit + (3 if bounded_claims else 0)):
            if len(results) >= limit:
                break
            if drain_requested(stop_requested):
                diagnostics["stop_reason"] = "STOP_REQUESTED"
                break
            if deadline is not None and self.monotonic() >= deadline:
                diagnostics["stop_reason"] = "BUDGET_EXHAUSTED"
                break
            refresh_hot = (
                bounded_hot_discovery
                and claim_page is not None
                and hot_discovery_rounds < 4
                and claim_page_reads < 4
                and self.monotonic() - last_hot_discovery >= 5
            )
            diagnostics["stage"] = "CLAIM"
            token = str(uuid4())
            claimed_at = time.perf_counter()
            rediscovery_ms = 0.0
            # Claim just before execution, not an entire batch whose leases can
            # expire while preceding callbacks are running.
            with (
                self._claim_attempt(diagnostics, bounded_claims),
                self._connect() as conn,
            ):
                if refresh_hot:
                    # Recheck after connection/guard acquisition. Discovery and
                    # its checkpoint always share the same transaction.
                    if drain_requested(stop_requested):
                        diagnostics["stop_reason"] = "STOP_REQUESTED"
                        break
                    if deadline is not None and self.monotonic() >= deadline:
                        diagnostics["stop_reason"] = "BUDGET_EXHAUSTED"
                        break
                    rediscovery_at = time.perf_counter()
                    # Attempts, including rolled-back failures, spend the fixed
                    # per-batch discovery/window budget. Never retry in a loop.
                    hot_discovery_rounds += 1
                    diagnostics["hot_discovery_rounds"] = hot_discovery_rounds
                    last_hot_discovery = self.monotonic()
                    try:
                        # A savepoint keeps the prior usable claim window alive
                        # if auxiliary refresh fails. Both cursors and inserted
                        # tasks roll back; no partial discovery is certified.
                        with conn.transaction():
                            conn.execute("SET LOCAL jit=off")
                            scanned = self._discover_hot(
                                conn, now=worker.runtime._now()
                            )
                            claim_page_reads += 1
                            refreshed_page = bounded_claim_page(
                                conn,
                                consumer=consumer,
                                source=worker.source,
                                environment=worker.scope.environment,
                                now=worker.runtime._now(),
                                mode=mode,
                                advance_live=False,
                                include_hints=getattr(self, "live_task_hints", False)
                                is True,
                                rank_market_retry=getattr(
                                    self, "rank_market_retry", False
                                )
                                is True,
                            )
                        diagnostics["hot_discovery_scanned"] += scanned
                        claim_page = refreshed_page
                        # A timed refresh always rechecks the durable prefix;
                        # a prior local scan must not make its holes invisible.
                        live_scan_after = None
                    except Exception as exc:  # noqa: BLE001 - old window remains authoritative
                        diagnostics["failures"].append(
                            {
                                "stage": "HOT_DISCOVERY",
                                "error_code": diagnostic_code(exc),
                                "outcome": "RETAINED_PRIOR_WINDOW",
                            }
                        )
                    finally:
                        rediscovery_ms = (time.perf_counter() - rediscovery_at) * 1000
                        metrics["discovery_ms"] += rediscovery_ms
                        metrics.update(
                            hot_discovery_rounds=hot_discovery_rounds,
                            hot_discovery_scanned=diagnostics["hot_discovery_scanned"],
                        )
                    if drain_requested(stop_requested):
                        diagnostics["stop_reason"] = "STOP_REQUESTED"
                        break
                    if deadline is not None and self.monotonic() >= deadline:
                        diagnostics["stop_reason"] = "BUDGET_EXHAUSTED"
                        break
                if bounded_claims and claim_page is None:
                    claim_page = bounded_claim_page(
                        conn,
                        consumer=consumer,
                        source=worker.source,
                        environment=worker.scope.environment,
                        now=worker.runtime._now(),
                        mode=mode,
                        advance_live=False,
                        live_scan_after=live_scan_after,
                        include_hints=getattr(self, "live_task_hints", False) is True,
                        rank_market_retry=getattr(self, "rank_market_retry", False)
                        is True,
                    )
                    claim_page_reads += 1
                if claim_page is not None:
                    diagnostics["live_hint_status"] = claim_page.get(
                        "live_hint_status", "DISABLED"
                    )
                    if getattr(self, "rank_market_retry", False) is True:
                        diagnostics["market_retry_rank_status"] = claim_page.get(
                            "market_retry_rank_status", "DISABLED"
                        )
                    diagnostics["claim_window"] = {
                        key: claim_page[key]
                        for key in ("live_scanned", "history_scanned")
                    }
                key_filter = "AND t.signal_id=q.signal_id " if bounded_claims else ""
                physical_column = ",t.ctid AS task_tid" if bounded_claims else ""
                update_locator = "AND t.ctid=due.task_tid" if bounded_claims else ""
                # The checkpoint order is (expiry, identity), not arrival time.
                # Keep the bounded tie-break consistent with that seek even if
                # task insertion timestamps follow a different catalog order.
                tail_order = (
                    "t.signal_id,t.next_attempt_at"
                    if bounded_claims
                    else "t.next_attempt_at,t.signal_id"
                )
                # Reserve an explicit bounded historical share. Small batches
                # still alternate across persisted windows, even when their
                # time budget stops before the configured reservation slot.
                history_turn = bounded_claims and (
                    (len(results) == 0 and claim_page["prefer_history"])
                    or (
                        limit >= self.history_recovery_every
                        and len(results) % self.history_recovery_every
                        == self.history_recovery_every - 1
                    )
                )
                lane_order = ""
                lane_args = ()
                decision_member = (
                    "(SELECT d.signal_id FROM v2_strategy_decisions d "
                    "WHERE d.consumer=%s AND d.signal_id>=t.signal_id "
                    "ORDER BY d.signal_id LIMIT 1)=t.signal_id"
                    if bounded_claims
                    else "EXISTS (SELECT 1 FROM v2_strategy_decisions d "
                    "WHERE d.consumer=%s AND d.signal_id=t.signal_id)"
                )
                decision_priority = (
                    "(SELECT d.signal_id FROM v2_strategy_decisions d "
                    "WHERE d.consumer=t.consumer AND d.signal_id>=t.signal_id "
                    "ORDER BY d.signal_id LIMIT 1)=t.signal_id"
                    if bounded_claims
                    else "EXISTS (SELECT 1 FROM v2_strategy_decisions d "
                    "WHERE d.consumer=t.consumer AND d.signal_id=t.signal_id)"
                )
                if bounded_claims:
                    if history_turn:
                        lane_order = (
                            "CASE WHEN t.signal_id=ANY(%s::uuid[]) AND "
                            "((s.snapshot->>'expires_at_ms')::bigint<=%s OR "
                            + decision_priority
                            + ") THEN 0 "
                            "WHEN t.signal_id=ANY(%s::uuid[]) THEN 1 ELSE 2 END,"
                        )
                        lane_args = (
                            claim_page["history_ids"],
                            worker.runtime._now(),
                            claim_page["live_ids"],
                        )
                    else:
                        lane_order = (
                            "CASE WHEN t.signal_id=ANY(%s::uuid[]) THEN 0 ELSE 1 END,"
                        )
                        lane_args = (claim_page["live_ids"],)
                    # A bounded explicit share lets freshly requested market
                    # data be rechecked while never-attempted work is present.
                    # History turns retain precedence; canonical due/lease and
                    # freshness checks remain unchanged. No retry is created.
                    market_retry_turn = (
                        hot_only
                        and self.market_retry_every > 0
                        and not history_turn
                        and len(results) % self.market_retry_every == 2
                    )
                    if market_retry_turn:
                        lane_order += (
                            "CASE WHEN t.signal_id=ANY(%s::uuid[]) "
                            "AND t.attempts>0 AND t.error_code=ANY(%s::text[]) "
                            "AND (s.snapshot->>'observed_at')::bigint<=%s "
                            "AND (s.snapshot->>'expires_at_ms')::bigint>%s "
                            "THEN 0 ELSE 1 END,"
                        )
                        lane_args += (
                            claim_page["live_ids"],
                            ["CANDLE_ARCHIVE_STALE", "CANDLE_HISTORY_INCOMPLETE"],
                            worker.runtime._now(),
                            worker.runtime._now(),
                        )
                        indexed_retries = claim_page.get("live_market_retry_ids", [])
                        if indexed_retries:
                            # Preserve the bounded hint order: oldest due by
                            # default, optionally current head timestamps for
                            # quant. Neither order grants claim eligibility.
                            lane_order += "COALESCE(array_position(%s::uuid[],t.signal_id),2147483647),"
                            lane_args += (indexed_retries,)
                    lane_order += (
                        "CASE WHEN t.signal_id=ANY(%s::uuid[]) AND t.attempts=0 "
                    )
                    lane_args += (claim_page["live_ids"],)
                    if not history_turn:
                        # A bounded page is a discovery hint, not a cached TTL
                        # permit. Its head/rotation may expire before refresh.
                        # Keep current first attempts ahead of those stale
                        # members, including high UUIDs supplied only by the
                        # first-attempt index. Explicit history/decision and
                        # market-retry reservation turns retain their order.
                        lane_order += (
                            "AND (s.snapshot->>'observed_at')::bigint<=%s "
                            "AND (s.snapshot->>'expires_at_ms')::bigint>%s "
                        )
                        lane_args += (worker.runtime._now(), worker.runtime._now())
                    lane_order += "THEN 0 ELSE 1 END,"
                    if not history_turn:
                        # Head/rotation are discovery fairness hints, not a
                        # reason for a later deadline to jump an earlier live
                        # first attempt supplied only by the bounded index.
                        # Use the original deadline within that first-attempt
                        # class; equal deadlines still keep lane fairness below.
                        # History and market-retry reservations retain their
                        # preceding sort keys and canonical eligibility checks.
                        lane_order += (
                            "CASE WHEN t.signal_id=ANY(%s::uuid[]) AND t.attempts=0 "
                            "AND (s.snapshot->>'observed_at')::bigint<=%s "
                            "AND (s.snapshot->>'expires_at_ms')::bigint>%s "
                            "THEN (s.snapshot->>'expires_at_ms')::bigint "
                            "ELSE NULL END ASC NULLS LAST,"
                        )
                        lane_args += (
                            claim_page["live_ids"],
                            worker.runtime._now(),
                            worker.runtime._now(),
                        )
                    # Within equal first-attempt deadlines, preserve both live
                    # lanes' share. A hot prefix cannot starve the rotating tail
                    # at the same deadline, nor can tail retries hide late first
                    # attempts committed behind the cursor. The persisted
                    # preference also alternates single-attempt disposable jobs.
                    live_lane = (
                        "live_head_ids"
                        if (len(results) + int(claim_page["prefer_history"])) % 2 == 0
                        else "live_rotating_ids"
                    )
                    lane_order += (
                        "CASE WHEN t.signal_id=ANY(%s::uuid[]) THEN 0 ELSE 1 END,"
                    )
                    lane_args += (claim_page[live_lane],)
                claim_started_ms = _claim_wall_ms()
                row = conn.execute(
                    f"""WITH {ready_cte} due AS (
                    SELECT t.signal_id{physical_column} FROM {task_source}
                    JOIN v2_inbound_signals s ON s.signal_id=t.signal_id
                    WHERE t.consumer=%s AND s.source=%s AND s.environment=%s
                    {key_filter}
                    AND ({completion_check}) AND t.next_attempt_at<=clock_timestamp()
                    AND (t.lease_until IS NULL OR t.lease_until<clock_timestamp())
                    AND NOT (t.signal_id=ANY(%s::uuid[]))
                    AND (%s OR s.snapshot->>'signal'=ANY(%s::text[])
                        OR t.error_code IS NOT NULL
                        OR {decision_member})
                    ORDER BY {lane_order} CASE
                        WHEN {decision_priority} THEN 0
                        WHEN (s.snapshot->>'observed_at')::bigint<=%s
                            AND (s.snapshot->>'expires_at_ms')::bigint>%s
                            THEN CASE WHEN t.error_code=ANY(%s::text[]) THEN 1 ELSE 2 END
                        ELSE 3 END,
                        CASE WHEN s.snapshot->>'signal'=ANY(%s::text[]) THEN 0 ELSE 1 END,
                        (s.snapshot->>'expires_at_ms')::bigint,{tail_order} LIMIT 1
                    FOR UPDATE OF t SKIP LOCKED)
                    UPDATE v2_strategy_tasks t SET attempts=attempts+1,lease_token=%s,
                    lease_until=clock_timestamp()+%s*interval '1 second'
                    FROM due WHERE t.consumer=%s AND t.signal_id=due.signal_id
                    {update_locator}
                    RETURNING t.signal_id::text,t.attempts,t.error_code""",
                    (
                        *(
                            (claim_page["signal_ids"], consumer)
                            if bounded_claims
                            else ((consumer,) if mode == "READY" else ())
                        ),
                        consumer,
                        worker.source,
                        worker.scope.environment,
                        list(results),
                        not hot_only or self.actionable_events is None,
                        list(self.actionable_events or ()),
                        consumer,
                        *lane_args,
                        worker.runtime._now(),
                        worker.runtime._now(),
                        sorted(JEV_CONTINUATION_CODES),
                        list(self.priority_events),
                        token,
                        lease_seconds,
                        consumer,
                    ),
                ).fetchone()
                claim_ended_ms = _claim_wall_ms()
                if bounded_claims:
                    cursor = claim_live_progress(
                        claim_page, signal_id=None if row is None else row[0]
                    )
                    if cursor is not None:
                        checkpoint_claim_live(
                            conn,
                            consumer=consumer,
                            source=worker.source,
                            environment=worker.scope.environment,
                            cursor=cursor,
                        )
                        claim_page["live_checkpoint"] = cursor
            metrics["claim_ms"] += (
                time.perf_counter() - claimed_at
            ) * 1000 - rediscovery_ms
            if row is None:
                if bounded_claims and claim_page_reads < 4:
                    # Preserve bounded rotation past an unavailable page, but
                    # never persist its unattempted holes as completed progress.
                    # Next batch/timed refresh resumes from canonical progress.
                    fully_attempted = (
                        claim_page.get("live_progress_attached", False)
                        and "live_contiguous_done" in claim_page
                        and all(
                            str(identity) in claim_page["live_contiguous_done"]
                            for identity in claim_page["live_rotating_ids"]
                        )
                    )
                    live_scan_after = (
                        None if fully_attempted else claim_page["live_tail"]
                    )
                    claim_page = None
                    continue
                diagnostics["stop_reason"] = (
                    "NO_DUE_TASK_IN_WINDOW" if bounded_claims else "NO_DUE_TASK"
                )
                break
            signal_id, attempt, previous_error = row
            error = None
            wait_reason = None
            outcome = None
            jev_pending = False
            jev_quota_wait = False
            snapshot = None
            context_at = time.perf_counter()
            consuming_at = None
            diagnostics["stage"] = "READ"
            try:
                if drain_requested(stop_requested):
                    raise _DrainAttempt()
                reject = getattr(worker, "reject_completed_jev", None)
                if previous_error in JEV_CONTINUATION_CODES and callable(reject):
                    outcome = reject(signal_id, lease_token=token)
                    if drain_requested(stop_requested):
                        raise _DrainAttempt()
                    if (
                        outcome is None
                        and deadline is not None
                        and self.monotonic() >= deadline
                    ):
                        outcome = {"status": "DEFERRED", "reason": JEV_PENDING_RETRY}
                        diagnostics["stop_reason"] = (
                            "BUDGET_EXPIRED_DURING_NEGATIVE_CHECK"
                        )
                    if outcome is not None:
                        results[signal_id] = outcome["status"]
                        if outcome["status"] == "IGNORED":
                            diagnostics.setdefault("jev_terminal_vetoes", []).append(
                                {
                                    "signal_id": signal_id,
                                    "fresh_account_recheck": "NOT_RUN_TERMINAL_VETO",
                                    "execution_authorized": False,
                                }
                            )
                        # Keep the common lease-token-guarded ACK below; do not
                        # start context acquisition for an immutable rejection.
                        raise _TerminalJevVeto()
                with self._connect() as conn:
                    snapshot, stored, receipt = worker._read(conn, signal_id)
                if drain_requested(stop_requested):
                    raise _DrainAttempt()
                now = worker.runtime._now()
                # Recovery must not depend on a fresh market snapshot. In
                # particular an unavailable feed cannot prevent expiry handling.
                eligible_for_context = (
                    stored is None
                    and receipt is None
                    and snapshot["signal"] != "EVENT_END"
                    and snapshot["observed_at"] <= now < snapshot["expires_at_ms"]
                )
                needs_context = False
                if eligible_for_context:
                    diagnostics["stage"] = "CONTEXT_POLICY"
                    needs_context = self.context_required(deepcopy(snapshot))
                    if type(needs_context) is not bool:
                        raise TypeError("context policy must return bool")
                diagnostics["stage"] = "CONTEXT"
                if drain_requested(stop_requested):
                    raise _DrainAttempt()
                context = (
                    self.context_provider(deepcopy(snapshot)) if needs_context else {}
                )
                if drain_requested(stop_requested):
                    raise _DrainAttempt()
                consuming_at = time.perf_counter()
                diagnostics["stage"] = "CONSUME"
                metrics["context_ms"] += (consuming_at - context_at) * 1000
                outcome = worker.consume(signal_id, context=context)
                jev_pending = (
                    outcome.get("status") == "DEFERRED"
                    and outcome.get("reason") == JEV_PENDING_RETRY
                )
                outcome = self._review_pending_once(
                    outcome,
                    signal_id=signal_id,
                    snapshot=snapshot,
                    token=token,
                    deadline=deadline,
                    stop_requested=stop_requested,
                    diagnostics=diagnostics,
                    metrics=metrics,
                )
                results[signal_id] = outcome["status"]
            except _TerminalJevVeto:
                pass
            except _DrainAttempt:
                # Only our lease-token guarded ACK below releases this attempt.
                # No decision/receipt is invented and no other lease is cleared.
                results[signal_id] = "DRAINED"
                diagnostics["stop_reason"] = "STOP_REQUESTED"
            except Exception as exc:  # noqa: BLE001 - poison signals cannot stop other tasks
                error = diagnostic_code(exc)
                # Explicit capacity/position gates are expected waits, not a
                # dependency failure that blocks unrelated prepared orders.
                wait_reason = candidate_wait_reason(exc, stage=diagnostics["stage"])
                results[signal_id] = "DEFERRED" if wait_reason else "UNAVAILABLE"
                jev_quota_wait = (
                    type(exc) is ValueError
                    and error == "ADMISSION_BUDGET_UNAVAILABLE"
                    and diagnostics["stage"] == "CONTEXT"
                    and (jev_pending or previous_error in JEV_CONTINUATION_CODES)
                )
                if error in CANDIDATE_CONTEXT_WAITS and (
                    type(exc) is not ValueError or diagnostics["stage"] != "CONTEXT"
                ):
                    # The task's persisted cause is evidence for a later
                    # bounded abstention. Matching text from another stage or
                    # exception class must never become that prior proof.
                    error = type(exc).__name__
                if (
                    wait_reason is not None
                    and error in TERMINAL_CONTEXT_FAILURES
                    and previous_error == error
                    and attempt >= self.context_failure_attempts
                ):
                    try:
                        resolution = worker.reject_candidate_context(
                            signal_id,
                            cause=error,
                            lease_token=token,
                            attempt=attempt,
                            minimum_attempts=self.context_failure_attempts,
                        )
                    except Exception as resolution_error:  # noqa: BLE001 - failed durable resolution is a real dependency failure
                        diagnostics["stage"] = "CONTEXT_RESOLUTION"
                        error = diagnostic_code(resolution_error)
                        wait_reason = None
                        results[signal_id] = "UNAVAILABLE"
                    else:
                        if resolution is not None:
                            results[signal_id] = resolution["status"]
                            wait_reason = None
                            metrics["candidate_resolutions"] = (
                                metrics.get("candidate_resolutions", 0) + 1
                            )
                            diagnostics.setdefault("candidate_resolutions", []).append(
                                {
                                    "signal_id": signal_id,
                                    "cause": error,
                                    "attempt": attempt,
                                    "outcome": resolution["status"],
                                    "decision_id": resolution.get("decision_id"),
                                    "execution_authorized": False,
                                }
                            )
                if (
                    error
                    in EXPECTED_ADMISSION_WAITS
                    | EXPECTED_CONTEXT_WAITS
                    | CANDIDATE_CONTEXT_WAITS.keys()
                    and not isinstance(exc, ValueError)
                ):
                    error = type(exc).__name__
                diagnostics["failures"].append(
                    {
                        "signal_id": signal_id,
                        "attempt": attempt,
                        "stage": diagnostics["stage"],
                        "error_code": error,
                        "outcome": results[signal_id],
                    }
                )
            finally:
                if consuming_at is None:
                    metrics["context_ms"] += (time.perf_counter() - context_at) * 1000
                else:
                    metrics["consume_ms"] += (time.perf_counter() - consuming_at) * 1000
                _record_claim_counts(
                    diagnostics,
                    attempt=attempt,
                    previous_error=previous_error,
                    snapshot=snapshot,
                    claim_started_ms=claim_started_ms,
                    claim_ended_ms=claim_ended_ms,
                )
            observation = (
                typed_candidate_wait(outcome)
                if self.typed_candidate_diagnostics and error is None
                else None
            )
            if observation is not None:
                diagnostics.setdefault("typed_candidate_waits", []).append(
                    {"signal_id": signal_id, **observation}
                )
            if (
                getattr(worker, "requires_audited_expiry", False)
                and error is None
                and isinstance(outcome, dict)
                and outcome.get("status") == "DEFERRED"
                and outcome.get("reason")
                in {
                    "STRATEGY_FROZEN_CANDIDATE_REQUIRED",
                    "STRATEGY_CANDIDATE_NOT_YET_CURRENT",
                }
            ):
                diagnostics.setdefault("typed_waits", []).append(
                    {
                        "signal_id": signal_id,
                        "reason": outcome["reason"],
                        "execution_authorized": False,
                    }
                )
            if (
                getattr(worker, "requires_audited_expiry", False)
                and error is None
                and isinstance(outcome, dict)
                and outcome.get("status") == "UNCHANGED"
                and outcome.get("intent_status") == "UNKNOWN"
                and outcome.get("reason") == "STRATEGY_INTENT_RECONCILIATION_REQUIRED"
            ):
                # Not a failed order or permission to retry its submission.
                # Keep the task pending with a visible, bounded-backoff reason.
                error = "STRATEGY_INTENT_RECONCILIATION_REQUIRED"
                diagnostics.setdefault("reconciliation_waits", []).append(
                    {
                        "signal_id": signal_id,
                        "intent_id": outcome.get("intent_id"),
                        "reason": error,
                        "execution_authorized": False,
                    }
                )
            delay = (
                interval_seconds
                if error is None
                else max(interval_seconds, min(300, 2 ** min(attempt, 9)))
            )
            continuation = None
            if results[signal_id] == "DEFERRED":
                if jev_quota_wait:
                    continuation = JEV_QUOTA_RETRY
                elif (
                    error is None
                    and isinstance(outcome, dict)
                    and outcome.get("reason") in JEV_PENDING_REASONS
                ):
                    continuation = outcome["reason"]
            if continuation is not None:
                # This marker is scheduling metadata, not model/risk authority.
                # The next lease still rebuilds context and verifies the original
                # binding/deadline. No extra attempt in this run, no new queue,
                # no larger evaluation budget and no management-lane credit.
                delay = JEV_CONTINUATION_RETRY_SECONDS
                diagnostics.setdefault("jev_continuations", []).append(
                    {
                        "signal_id": signal_id,
                        "reason": continuation,
                        "original_cause": error or continuation,
                        "retry_seconds": delay,
                        "execution_authorized": False,
                    }
                )
            if results[signal_id] == "DRAINED":
                delay = 0  # next owner may evaluate afresh; no artificial backoff
            if wait_reason is not None:
                # Persisted together with the cycle journal; tasks retain the
                # exact error code/backoff too. No decision, admission or receipt
                # is manufactured. Expiry handling remains context-independent.
                diagnostics.setdefault("candidate_waits", []).append(
                    {
                        "signal_id": signal_id,
                        "symbol": snapshot.get("symbol")
                        if isinstance(snapshot, dict)
                        else None,
                        "scope": "CANDIDATE",
                        "reason": wait_reason,
                        "error_code": error,
                        "retry_seconds": delay,
                        "signal_expires_at_ms": (
                            snapshot.get("expires_at_ms")
                            if isinstance(snapshot, dict)
                            else None
                        ),
                        "execution_authorized": False,
                    }
                )
            ack_at = time.perf_counter()
            diagnostics["stage"] = "ACK"
            completion_guard = ""
            if getattr(worker, "requires_audited_expiry", False):
                # A raw receipt/order is insufficient for typed work: read may
                # have rejected its proof, or a commit acknowledgement may have
                # been lost. Release this attempt but require a fresh verified
                # replay before marking it complete. Existing UNKNOWN orders
                # belong to order recovery; an order-free UNKNOWN intent does
                # not establish completed preparation.
                verified = (
                    error is None
                    and wait_reason is None
                    and isinstance(outcome, dict)
                    and outcome.get("execution_authorized") is False
                    and results[signal_id] == outcome.get("status")
                    and (
                        outcome.get("status")
                        in {"PREPARED", "EXISTING_ORDER", "IGNORED", "EXPIRED"}
                        or (
                            outcome.get("status") == "UNCHANGED"
                            and outcome.get("intent_status")
                            in {"REJECTED", "CANCELLED", "EXPIRED"}
                        )
                    )
                )
                if not verified:
                    completion_guard = "AND false"
            try:
                with self._connect() as conn:
                    # Derive completion from committed business records, never
                    # a callback's return value. INTENT alone is insufficient.
                    conn.execute(
                        f"""UPDATE v2_strategy_tasks t SET
                        completed_at=CASE WHEN EXISTS (
                            SELECT 1 FROM v2_signal_receipts r
                            LEFT JOIN v2_trade_intents i ON i.intent_id=r.intent_id
                            WHERE r.consumer=t.consumer AND r.signal_id=t.signal_id
                            {completion_guard}
                            AND (r.outcome<>'INTENT' OR i.status<>'RECEIVED'
                                OR EXISTS (SELECT 1 FROM v2_orders o WHERE o.episode_id=i.intent_id))
                        ) THEN clock_timestamp() ELSE NULL END,
                        next_attempt_at=clock_timestamp()+%s*interval '1 second',
                        lease_token=NULL,lease_until=NULL,error_code=%s
                        WHERE t.consumer=%s AND t.signal_id=%s AND t.lease_token=%s""",
                        (
                            delay,
                            continuation
                            or error
                            or (
                                observation["task_code"]
                                if observation is not None
                                else None
                            ),
                            consumer,
                            signal_id,
                            token,
                        ),
                    )
            except Exception as exc:  # noqa: BLE001 - lease expiry retries lost scheduling acknowledgement
                results[signal_id] = "UNAVAILABLE"
                diagnostics["failures"].append(
                    {
                        "signal_id": signal_id,
                        "attempt": attempt,
                        "stage": "ACK",
                        "error_code": diagnostic_code(exc),
                        "outcome": "UNAVAILABLE",
                    }
                )
            finally:
                metrics["ack_ms"] += (time.perf_counter() - ack_at) * 1000
            if drain_requested(stop_requested):
                diagnostics["stop_reason"] = "STOP_REQUESTED"
                break
            if stop_on_prepared and results[signal_id] == "PREPARED":
                diagnostics["stop_reason"] = "PREPARED_YIELD"
                break
        diagnostics.setdefault("stop_reason", "BATCH_LIMIT")
        diagnostics["stage"] = "COMPLETE"
        metrics.update(
            processed=len(results), elapsed_ms=(time.perf_counter() - started) * 1000
        )
        # Business evidence deliberately forbids floats; persist integer ms.
        self.last_run_metrics = {key: round(value) for key, value in metrics.items()}
        return results
