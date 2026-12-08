"""Fixed Testnet typed entry target, executed only by the bounded job owner.

The disabled mode needs no venue keys and performs only metadata maintenance
and catalog observation. Enabled mode is explicit and still requires ACTIVE
route/deployment, current capital guards and exact immutable plan evidence.
No legacy evaluator, model, Redis context or dynamic import name is accepted.
"""

import json
import math
import time
from collections import Counter
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from uuid import UUID

from services.v2_entry_worker import EntryPorts
from services.v2_execution_guard import create_execution_guard
from services.v2_management_runtime import ManagementBinding
from services.v2_strategy_catalog_scan import scan_catalog_cycle
from services.v2_strategy_entry_job import (
    S3_ENTRY_MAX_BATCH,
    EntryJobSpec,
    entry_transaction,
    run_entry_work,
)
from v2_core.account_risk import _lock
from v2_core.scheduling import CLAIM_COUNT_FIELDS, typed_candidate_wait
from v2_core.shared_market import MarketPolicy
from v2_core.strategy_plan import PLAN_SCHEMA
from v2_core.strategy_registry import StrategySpec, strategy_identifier

SPEC = StrategySpec(
    "causal-trend", "causal-trend-v1", PLAN_SCHEMA, "causal-structure-v1", "risk-trail"
)
_SOURCE_BATCH_PREFIXES = (
    ("quant", "QUANT"),
    ("tv_bridge", "TV"),
    ("s3", "S3"),
)


@dataclass(frozen=True)
class StrategyJobConfig:
    entry: EntryJobSpec
    entries_enabled: bool = False
    selected_leverage: int = 2
    scan_limit: int = 100
    source_batches: tuple = ()
    quant_retry_every: int = 5
    s3_history_recovery_every: int = 5
    dispatch_busy_budget_ms: int = 0
    dispatch_busy_retry_ms: int = 100
    certified_market_cache: bool = False
    quant_market_retry_rank: bool = False
    account_read_workers: int = 1

    def __post_init__(self):
        if (
            type(self.entry) is not EntryJobSpec
            or self.entry.specs != (SPEC,)
            or type(self.entries_enabled) is not bool
            or type(self.certified_market_cache) is not bool
            or type(self.quant_market_retry_rank) is not bool
            or type(self.account_read_workers) is not int
            or not 1 <= self.account_read_workers <= 2
            or type(self.selected_leverage) is not int
            or self.selected_leverage not in {2, 3, 5}
            or type(self.scan_limit) is not int
            or not 1 <= self.scan_limit <= 100
            or type(self.quant_retry_every) is not int
            or (self.quant_retry_every != 0 and not 3 <= self.quant_retry_every <= 20)
            or type(self.s3_history_recovery_every) is not int
            or not 5 <= self.s3_history_recovery_every <= 20
            or type(self.dispatch_busy_budget_ms) is not int
            or not 0 <= self.dispatch_busy_budget_ms <= 5000
            or type(self.dispatch_busy_retry_ms) is not int
            or not 50 <= self.dispatch_busy_retry_ms <= 500
        ):
            raise ValueError("TYPED_STRATEGY_JOB_CONFIG_REQUIRED")
        if type(self.source_batches) is not tuple:
            raise ValueError("TYPED_STRATEGY_JOB_CONFIG_REQUIRED")
        if not self.source_batches:
            return
        if len(self.source_batches) != 3:
            raise ValueError("TYPED_STRATEGY_JOB_CONFIG_REQUIRED")
        sources = set()
        for item in self.source_batches:
            if (
                type(item) is not tuple
                or len(item) != 3
                or type(item[0]) is not str
                or item[0] not in {"quant", "tv_bridge", "s3"}
                or item[0] in sources
                or type(item[1]) is not int
                or not 1 <= item[1] <= (S3_ENTRY_MAX_BATCH if item[0] == "s3" else 100)
                or type(item[2]) is not int
                or not 100 <= item[2] <= 60000
            ):
                raise ValueError("TYPED_STRATEGY_JOB_CONFIG_REQUIRED")
            sources.add(item[0])
        if sources != {"quant", "tv_bridge", "s3"}:
            raise ValueError("TYPED_STRATEGY_JOB_CONFIG_REQUIRED")


def typed_entry_ports_for(tenant, target, values):
    """Controller-side metadata only; credentials stay inside the child job."""
    from services.v2_managed_testnet import scope_for

    mode = values.get("V2_CONTROLLER_ENABLE_ENTRIES", "false")
    leverage = values.get("V2_TYPED_LEVERAGE", "2")
    instance = values.get("V2_TYPED_INSTANCE", "causal-trend-v1")
    certified_cache = values.get("V2_TYPED_CERTIFIED_MARKET_CACHE", "false")
    retry_rank = values.get("V2_TYPED_QUANT_MARKET_RETRY_RANK", "false")
    strategy_identifier(instance)
    if (
        values.get("V2_ENVIRONMENT", "SANDBOX") != "SANDBOX"
        or mode not in {"true", "false"}
        or leverage not in {"2", "3", "5"}
        or type(certified_cache) is not str
        or certified_cache not in {"true", "false"}
        or type(retry_rank) is not str
        or retry_rank not in {"true", "false"}
    ):
        raise ValueError("TYPED_STRATEGY_EXPLICIT_TESTNET_MODE_REQUIRED")

    # Count and wall-time are independent bounds. A tiny consumption limit
    # must not also throttle discovery; the typed scheduler owns its separate
    # bounded hot page. Keep time for maintenance/dispatch inside the enclosing
    # process budget, whose stop/kill fence remains authoritative.
    def bounded_setting(name, default, low, high):
        raw = values.get(name, str(default))
        if (
            type(raw) is not str
            or not raw.isascii()
            or not raw.isdecimal()
            or not low <= int(raw) <= high
        ):
            raise ValueError("TYPED_ENTRY_BATCH_CONFIG_INVALID")
        return int(raw)

    batch_limit = bounded_setting("V2_TYPED_ENTRY_BATCH_LIMIT", 40, 1, 100)
    batch_budget = bounded_setting("V2_TYPED_ENTRY_BATCH_BUDGET_MS", 20000, 100, 60000)
    process_budget = bounded_setting("V2_ENTRY_WORK_MS", 90000, 60000, 300000)
    if batch_budget > process_budget - 5000:
        raise ValueError("TYPED_ENTRY_BATCH_CONFIG_INVALID")
    source_batches = ()
    if any(
        f"V2_TYPED_{prefix}_BATCH_{suffix}" in values
        for _, prefix in _SOURCE_BATCH_PREFIXES
        for suffix in ("LIMIT", "BUDGET_MS")
    ):
        source_batches = tuple(
            (
                source,
                bounded_setting(
                    f"V2_TYPED_{prefix}_BATCH_LIMIT",
                    batch_limit,
                    1,
                    S3_ENTRY_MAX_BATCH if source == "s3" else 100,
                ),
                bounded_setting(
                    f"V2_TYPED_{prefix}_BATCH_BUDGET_MS", batch_budget, 100, 60000
                ),
            )
            for source, prefix in _SOURCE_BATCH_PREFIXES
        )
        if any(budget > process_budget - 5000 for _, _, budget in source_batches):
            raise ValueError("TYPED_ENTRY_BATCH_CONFIG_INVALID")
    binding = ManagementBinding(
        scope_for(tenant, target),
        tenant,
        target["target_registry"],
        target["binding_version"],
        target["epoch"],
        target["worker_token"],
    )
    entry = EntryJobSpec(
        binding,
        instance,
        (SPEC,),
        (SPEC.entry_handler,),
        (SPEC.exit_handler,),
        (PLAN_SCHEMA,),
        limit=batch_limit,
        budget_ms=batch_budget,
    )
    config = StrategyJobConfig(
        entry,
        mode == "true",
        int(leverage),
        source_batches=source_batches,
        quant_retry_every=bounded_setting("V2_TYPED_QUANT_RETRY_EVERY", 5, 0, 20),
        s3_history_recovery_every=bounded_setting(
            "V2_TYPED_S3_HISTORY_RECOVERY_EVERY", 5, 5, 20
        ),
        dispatch_busy_budget_ms=bounded_setting(
            "V2_TYPED_DISPATCH_BUSY_BUDGET_MS", 0, 0, 5000
        ),
        dispatch_busy_retry_ms=bounded_setting(
            "V2_TYPED_DISPATCH_BUSY_RETRY_MS", 100, 50, 500
        ),
        certified_market_cache=certified_cache == "true",
        quant_market_retry_rank=retry_rank == "true",
        account_read_workers=bounded_setting("V2_TYPED_ACCOUNT_READ_WORKERS", 1, 1, 2),
    )
    return EntryPorts(
        binding, typed_runtime_job, (config,), ("quant", "tv_bridge", "s3")
    )


def _clock():
    return time.time_ns() // 1000000


def _history_diagnostic(result, source):
    """One bounded failed-page journal record; no SQL, identities or payloads.

    The child otherwise returns only a status string. Preserve the failing
    stage so a cold-history timeout cannot hide behind a generic batch alert.
    Logging never changes hot work, dispatch, or order reconciliation.
    """
    error = result.get("history_error")
    if not error:
        return
    code = (
        error
        if type(error) is str
        and error
        in {
            "QueryCanceled",
            "LockNotAvailable",
            "OperationalError",
            "InterfaceError",
            "TimeoutError",
            "DeadlockDetected",
            "SerializationFailure",
            "InsufficientPrivilege",
            "UndefinedTable",
            "UndefinedColumn",
            "HISTORY_PAGE_BUDGET_EXHAUSTED",
            "STRATEGY_HISTORY_PROGRESS_REQUIRED",
            "STRATEGY_SIGNAL_WINDOW_DEPLOYMENT_REQUIRED",
            "STRATEGY_SIGNAL_WINDOW_HISTORY_INVALID",
        }
        else "HISTORY_UNAVAILABLE"
    )
    details = result.get("history_diagnostics")
    details = details if type(details) is dict else {}
    phase = details.get("phase")
    payload = {
        "component": "typed-entry-history",
        "status": "DEGRADED",
        "error_code": code,
        "source": source
        if type(source) is str and source in {"quant", "tv_bridge", "s3"}
        else "UNKNOWN",
        "phase": phase
        if type(phase) is str
        and phase
        in {"CONNECT_SETUP", "PAGE_READ", "DISCOVERY_WRITE", "COMMIT", "COMPLETE"}
        else "UNKNOWN",
    }
    for key in ("budget_ms", "page_size", "scanned", "elapsed_ms"):
        value = details.get(key)
        if type(value) is int and 0 <= value <= 3600000:
            payload[key] = value
    try:
        print(json.dumps(payload, separators=(",", ":")), flush=True)
    except Exception:  # noqa: BLE001,S110 - diagnostics cannot control trading
        pass


_BATCH_FAILURE_CODES = frozenset(
    {
        "QueryCanceled",
        "LockNotAvailable",
        "OperationalError",
        "InterfaceError",
        "TimeoutError",
        "DeadlockDetected",
        "SerializationFailure",
        "InsufficientPrivilege",
        "UndefinedTable",
        "UndefinedColumn",
        "CANDLE_HISTORY_INCOMPLETE",
        "CANDLE_ARCHIVE_STALE",
        "CANDLE_ARCHIVE_READ_FAILED",
        "CANDLE_ARCHIVE_SCOPE",
        "CANDLE_ARCHIVE_CONFLICT",
        "CANDLE_ARCHIVE_PAYLOAD_INVALID",
        "CANDLE_ARCHIVE_PAYLOAD_BOUND",
        "CANDLE_ARCHIVE_BAR_INVALID",
        "CANDLE_ARCHIVE_ROW_INVALID",
        "CANDLE_ARCHIVE_ROW_BOUND",
        "CANDLE_ARCHIVE_CLOCK_REGRESSION",
        "CONTRACT_CATALOG_STALE",
        "STRATEGY_PRODUCER_MARKET_UNAVAILABLE",
        "STRATEGY_PRODUCER_FILTERS_INVALID",
        "STRATEGY_PRODUCER_MARKET_SCOPE_MISMATCH",
        "STRATEGY_PRODUCER_ACCOUNT_SCOPE_MISMATCH",
        "STRATEGY_PRODUCER_CATALOG_RULE_MISMATCH",
        "STRATEGY_PRODUCER_VENUE_FACTS_REQUIRED",
        "STRATEGY_PRODUCER_DEPLOYMENT_CHANGED",
        "STRATEGY_PRODUCER_EXPIRED_BEFORE_COMMIT",
        "STRATEGY_PRODUCER_FROZEN_POLICY_MISMATCH",
        "STRATEGY_PRODUCER_CONFIG_UNAVAILABLE",
        "SIZING_STALE_FACTS",
        "SIZING_FUTURE_FACTS",
        "EXECUTION_FENCED",
        "ADMISSION_BUDGET_UNAVAILABLE",
        "ACCOUNT_RISK_CAPACITY_UNAVAILABLE",
        "EXISTING_SYMBOL_POSITION",
    }
)

_BATCH_METRIC_BOUNDS = {
    **dict.fromkeys(
        (
            "elapsed_ms",
            "discovery_ms",
            "claim_ms",
            "context_ms",
            "consume_ms",
            "ack_ms",
        ),
        3600000,
    ),
    "processed": 100,
    "hot_discovery_rounds": 4,
    "hot_discovery_scanned": 1200,
}
_JOB_METRIC_BOUNDS = dict.fromkeys(
    (
        "elapsed_ms",
        "maintenance_ms",
        "scan_ms",
        "recovery_dispatch_ms",
        "entry_ms",
        "dispatch_ms",
    ),
    3600000,
)
_JOB_METRIC_BOUNDS.update(certified_hits=1000, certified_fallbacks=1000)
_PRODUCER_METRIC_BOUNDS = {
    **dict.fromkeys(
        (
            "state_read_ms",
            "deployment_ms",
            "catalog_ms",
            "market_read_ms",
            "candidate_build_ms",
            "account_facts_ms",
        ),
        3600000,
    ),
    "account_facts_calls": 1000,
}
_JOB_METRIC_BOUNDS.update(_PRODUCER_METRIC_BOUNDS)


def _bounded_metrics(values, bounds):
    """Only fixed metric names and finite, bounded plain numbers leave the job."""
    if type(values) is not dict:
        return {}
    result = {}
    for key, upper in bounds.items():
        value = values.get(key)
        if (type(value) is int and 0 <= value <= upper) or (
            key not in {"processed", "account_facts_calls"}
            and type(value) is float
            and math.isfinite(value)
            and 0 <= value <= upper
        ):
            result[key] = value
    return result


def _diagnostic_tick():
    try:
        return time.monotonic_ns() // 1000000
    except Exception:  # noqa: BLE001 - timing is never an execution dependency
        return None


@contextmanager
def _timed_stage(metrics, key):
    started = _diagnostic_tick()
    try:
        yield
    finally:
        try:
            ended = _diagnostic_tick()
            if type(started) is int and type(ended) is int and ended >= started:
                metrics[key] = ended - started
        except Exception:  # noqa: BLE001,S110 - retain original result/exception
            pass


def _job_diagnostic(metrics, source, status, started):
    """One per-job phase summary, including partial work on an exception path."""
    try:
        values = dict(metrics) if type(metrics) is dict else {}
        ended = _diagnostic_tick()
        if type(started) is int and type(ended) is int and ended >= started:
            values["elapsed_ms"] = ended - started
        payload = {
            "component": "typed-entry-job",
            "source": source
            if type(source) is str and source in {"quant", "tv_bridge", "s3"}
            else "UNKNOWN",
            "status": status
            if type(status) is str
            and status in {"COMPLETED", "BLOCKED", "BUSY", "STOPPED", "FAILED"}
            else "UNKNOWN",
            "metrics": _bounded_metrics(values, _JOB_METRIC_BOUNDS),
        }
        print(json.dumps(payload, separators=(",", ":"), allow_nan=False), flush=True)
    except Exception:  # noqa: BLE001,S110 - reporting cannot affect any job boundary
        pass


def _batch_diagnostic(result, source):
    """One bounded, identity-free summary, not a health/permission decision.

    NO_SETUP is kept separate from unknown data, stale facts and exceptions.
    Failed scans cannot become successful scans through this reporting path.
    The task's latest code is durable; journald receives only aggregate labels.
    """
    try:
        details = result.get("diagnostics")
        details = details if type(details) is dict else {}
        waits, failures = Counter(), Counter()
        truncated = False
        values = details.get("typed_candidate_waits", [])
        values = values if type(values) is list else []
        truncated |= len(values) > 100
        for value in values[:100]:
            value = value if type(value) is dict else {}
            clean = typed_candidate_wait(
                {
                    "status": "DEFERRED",
                    "execution_authorized": False,
                    "reason": value.get("reason"),
                    "observation": (
                        None
                        if value.get("observation") == "WAIT"
                        else value.get("observation")
                    ),
                }
            )
            waits[(clean["category"], clean["observation"], clean["reason"])] += 1
        values = details.get("failures", [])
        values = values if type(values) is list else []
        # Up to one consume failure plus one ACK failure per attempted task.
        truncated |= len(values) > 200
        for value in values[:200]:
            value = value if type(value) is dict else {}
            stage, code = value.get("stage"), value.get("error_code")
            stage = (
                stage
                if type(stage) is str
                and stage
                in {
                    "HOT_DISCOVERY",
                    "CLAIM",
                    "READ",
                    "CONTEXT_POLICY",
                    "CONTEXT",
                    "CONSUME",
                    "CONTEXT_RESOLUTION",
                    "ACK",
                    "CONFIGURATION",
                }
                else "UNKNOWN"
            )
            code = (
                code
                if type(code) is str and code in _BATCH_FAILURE_CODES
                else "ENTRY_UNAVAILABLE"
            )
            failures[(stage, code)] += 1
        signals = result.get("signals")
        status = result.get("status")
        processed_bound = (
            S3_ENTRY_MAX_BATCH if type(source) is str and source == "s3" else 100
        )
        payload = {
            "component": "typed-entry-batch",
            "source": source
            if type(source) is str and source in {"quant", "tv_bridge", "s3"}
            else "UNKNOWN",
            "status": status
            if type(status) is str and status in {"COMPLETED", "BLOCKED", "BUSY"}
            else "UNKNOWN",
            "processed": min(processed_bound, len(signals))
            if type(signals) is dict
            else 0,
            "metrics": _bounded_metrics(
                result.get("metrics"),
                {**_BATCH_METRIC_BOUNDS, "processed": processed_bound},
            ),
            "queue_paths": {
                key: value if type(value) is str and value in allowed else "UNKNOWN"
                for key, allowed in (
                    (
                        "live_hint_status",
                        {
                            "READY",
                            "DISABLED",
                            "LIVE_TASK_HINTS_SCHEMA_UNAVAILABLE",
                            "LIVE_TASK_HINTS_TRIGGER_INVALID",
                            "LIVE_TASK_HINTS_INDEX_INVALID",
                            "LIVE_TASK_HINTS_QUERY_UNAVAILABLE",
                        },
                    ),
                    (
                        "recent_discovery_status",
                        {
                            "BOUNDED_ARRIVAL_HEAD",
                            "DISABLED",
                            "FALLBACK_RECENT_INDEX_UNAVAILABLE",
                            "FALLBACK_RECENT_READ_UNAVAILABLE",
                        },
                    ),
                    (
                        "market_retry_rank_status",
                        {
                            "HEAD_ORDERED",
                            "EMPTY",
                            "DISABLED",
                            "MARKET_RETRY_RANK_UNAVAILABLE",
                        },
                    ),
                )
                if (value := details.get(key)) is not None
            },
            "wait_counts": [
                {
                    "stage": "CANDIDATE",
                    "category": category,
                    "observation": observation,
                    "reason": reason,
                    "count": count,
                }
                for (category, observation, reason), count in sorted(waits.items())
            ],
            "failure_counts": [
                {"stage": stage, "reason": reason, "count": count}
                for (stage, reason), count in sorted(failures.items())
            ],
            "truncated": truncated
            or (type(signals) is dict and len(signals) > processed_bound),
        }
        counts = details.get("claim_counts")
        if type(counts) is dict:
            payload["claim_counts"] = {
                key: value
                for key in CLAIM_COUNT_FIELDS
                if type(value := counts.get(key)) is int and 0 <= value <= 1000
            }
        print(json.dumps(payload, separators=(",", ":")), flush=True)
    except Exception:  # noqa: BLE001,S110 - neither malformed diagnostics nor stdout may stop dispatch
        pass


def _dispatch_diagnostic(outcomes):
    """Explain bounded dispatch waits without leaking order/account identity."""
    try:
        if type(outcomes) is not dict or not outcomes:
            return
        allowed = {
            "ACKNOWLEDGED",
            "FILLED",
            "PARTIALLY_FILLED",
            "REJECTED",
            "CANCELLED",
            "DENIED",
            "RACE_LOST",
            "UNKNOWN",
            "PREPARED",
            "DEFERRED_ACCOUNT_PROTOCOL_BUSY",
            "RECONCILIATION_REQUIRED",
        }
        counts = Counter(
            value if type(value) is str and value in allowed else "UNKNOWN"
            for value in list(outcomes.values())[:10]
        )
        print(
            json.dumps(
                {
                    "component": "typed-entry-dispatch",
                    "outcome_counts": dict(counts),
                    "truncated": len(outcomes) > 10,
                },
                separators=(",", ":"),
            ),
            flush=True,
        )
    except Exception:  # noqa: BLE001,S110 - diagnostic failure cannot change dispatch
        pass


def _bounded_connect(connect):
    @contextmanager
    def bounded():
        with connect() as conn:
            conn.execute("SET LOCAL statement_timeout='3s'")
            conn.execute("SET LOCAL lock_timeout='1s'")
            conn.execute("SET LOCAL idle_in_transaction_session_timeout='5s'")
            yield conn

    return bounded


def _configuration_preflight(connect, config):
    """Validate the actual published typed binding before credentials/network."""
    from services.v2_strategy_candidate_producer import validate_candidate_configuration
    from v2_core.strategy_deployment import StrategyDeployments

    spec = config.entry
    selected = StrategyDeployments(connect, spec.registry()).read(
        spec.binding.scope, spec.producer
    )
    validate_candidate_configuration(selected)


class BoundedRiskArchive:
    """Compatibility for risk provenance only, not legacy strategy evaluation."""

    def __init__(self, reader):
        self.reader = reader

    def read(self, target, start, end):
        if (
            type(start) is not int
            or type(end) is not int
            or start % 60000
            or end % 60000
            or end - start != 86400000
        ):
            raise ValueError("TYPED_RISK_WINDOW_REQUIRED")
        return list(reversed(self.reader.read(target, closed_at_ms=end).bars))


def _market_client():
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host="127.0.0.1",
        port=18123,
        database="trade_v2_testnet",
        username="tradev2strategy",
        password="",
        connect_timeout=1,
        send_receive_timeout=10,
        query_limit=0,
        query_retries=0,
    )


class _CertifiedCachePort:
    """Only one bounded read command is exposed to the candidate reader."""

    def __init__(self):
        import redis
        from redis.backoff import NoBackoff
        from redis.retry import Retry

        self._client = redis.Redis(
            unix_socket_path="/var/lib/trade-engine-v2/redis.sock",
            socket_connect_timeout=0.2,
            socket_timeout=0.2,
            retry_on_timeout=False,
            retry=Retry(NoBackoff(), 0),
        )

    def hmget(self, key, fields):
        if (
            type(key) is not str
            or not key.startswith("v2:incremental:SANDBOX:")
            or fields != ("version", "digest", "payload")
        ):
            raise ValueError("CANDLE_CACHE_READ_SCOPE")
        return self._client.hmget(key, fields)

    def close(self):
        self._client.close()


def _dispatch_runtime(
    connect,
    *,
    binding,
    guard,
    private,
    public,
    reader,
    stop,
    signed_connection_factory=None,
    risk_reference=None,
):
    """Only typed initial OPEN. Position management owns recovery and CLOSE."""
    from services.v2_shared_risk_reference import SharedRiskReference
    from services.v2_testnet_daemon_entry import BinanceTestnetMark, PrivateRatePermit
    from v2_core.binance import BinanceFutures
    from v2_core.errors import SubmissionNotSent
    from v2_core.guarded_transport import GuardedSignedRequest
    from v2_core.managed_portfolio import ManagedPortfolio
    from v2_core.runtime import DataRuntime
    from v2_core.shared_market import AdmissionBudget
    from v2_core.strategy_opening import StrategyOpeningGate
    from v2_core.strategy_plan_store import read_trade_plan
    from v2_core.transport import BinanceSignedTransport
    from v2_core.venue_readiness import GuardedOpeningSubmit, TestnetVenueReadiness
    from v2_core.venue_settings import TestnetSymbolSettings

    scope = binding.scope
    write = entry_transaction(connect, binding=binding, guard=guard, stop=stop)
    request = GuardedSignedRequest(
        BinanceSignedTransport(
            account_id=scope.account_id,
            environment="SANDBOX",
            api_key=private["api_key"],
            api_secret=private["api_secret"],
            clock_ms=_clock,
            permit=PrivateRatePermit(
                AdmissionBudget(connect, environment="SANDBOX"),
                entries=True,
                protection=False,
                exits=False,
            ),
            enable_trading=True,
            enable_testnet_settings=True,
            timeout=3,
            **(
                {"connection_factory": signed_connection_factory}
                if signed_connection_factory is not None
                else {}
            ),
        ),
        account_id=scope.account_id,
        environment="SANDBOX",
        guard=guard,
    )
    venue = BinanceFutures(request, account_id=scope.account_id, environment="SANDBOX")
    gate = StrategyOpeningGate(write, scope=scope, clock_ms=_clock)

    # Runner requests contain the original intent payload, not an intent_id
    # within it. Resolve the owning episode from the order, under the same scope.
    def risk(order):
        if stop.is_set() or order.get("leg") != "OPEN":
            return False
        with write() as conn:
            row = conn.execute(
                "SELECT episode_id::text FROM v2_orders WHERE order_id=%s",
                (order["order_id"],),
            ).fetchone()
            plan = read_trade_plan(conn, row[0]) if row is not None else None
            return plan is not None and plan.scope == scope

    def terms(order):
        result = gate.terms(order)
        if result is None:
            raise SubmissionNotSent("VENUE_READINESS_BLOCKED")
        return result

    portfolio = ManagedPortfolio(connect, request, scope=scope, clock_ms=_clock)
    submit = GuardedOpeningSubmit(
        write,
        # Dedicated session ownership must not hold an entry transaction
        # across venue I/O. Business writes still use the fenced write port.
        lock_connect=connect,
        readiness=TestnetVenueReadiness(
            request, scope=scope, clock_ms=_clock, portfolio=portfolio
        ),
        reference=BinanceTestnetMark(public, clock_ms=_clock),
        plan=terms,
        submit=venue.submit,
        configure=TestnetSymbolSettings(
            write,
            request,
            scope=scope,
            clock_ms=_clock,
            allow_writes=True,
            portfolio=portfolio,
        ).ensure,
        enabled=True,
        reduce_only_enabled=False,
        validate_reference=gate.validate_reference,
        validate_reduction=gate.validate_reduction,
    )
    return DataRuntime(
        write,
        scope=scope,
        submit=submit,
        query=venue.query,
        risk_check=risk,
        clock_ms=_clock,
        risk_reference=risk_reference
        or SharedRiskReference(
            connect, scope=scope, archive=BoundedRiskArchive(reader), clock_ms=_clock
        ),
    )


def _real_producer(connect, *, config, source, stop, guard, reader, private):
    from services.v2_liquidity_context import LiveDepth
    from services.v2_strategy_account_facts import SandboxStrategyAccountFacts
    from services.v2_strategy_candidate_producer import CandidateProducer
    from services.v2_strategy_market_demand import BoundedMarketDemand
    from services.v2_strategy_signal_maintenance import MaintainedEntryStore
    from services.v2_testnet_daemon_entry import PrivateRatePermit
    from v2_core import entry_controls, liquidity_controls
    from v2_core.managed_portfolio import publish_capital_snapshot
    from v2_core.public_market import BinancePublicMarket
    from v2_core.runtime_policy import PolicyStore
    from v2_core.shared_market import AdmissionBudget
    from v2_core.strategy_execution_context import POLICY_FIELDS, execution_context
    from v2_core.transport import BinanceSignedTransport

    binding, scope = config.entry.binding, config.entry.binding.scope
    budget = AdmissionBudget(connect, environment="SANDBOX")
    public = BinancePublicMarket(
        environment="SANDBOX", budget=budget, enabled=True, timeout=3
    )
    request = BinanceSignedTransport(
        account_id=scope.account_id,
        environment="SANDBOX",
        api_key=private["api_key"],
        api_secret=private["api_secret"],
        clock_ms=_clock,
        permit=PrivateRatePermit(budget, entries=False, protection=False, exits=False),
        timeout=3,
    )
    account = SandboxStrategyAccountFacts(
        connect,
        request,
        public,
        scope=scope,
        clock_ms=_clock,
        selected_leverage=config.selected_leverage,
        read_timeout_ms=3000,
        collection_timeout_ms=25000,
        read_workers=config.account_read_workers,
        stop=stop,
    )
    write = entry_transaction(connect, binding=binding, guard=guard, stop=stop)
    cached = {}

    def facts(state, deployment, frame):
        cached.clear()
        entry = entry_controls.read(connect, scope)
        liquidity = liquidity_controls.read(connect, scope)
        policy = PolicyStore(connect, scope).read().values
        if (
            entry.values["sizing.remaining_budget_enabled"]
            or entry.values["history.mode"] == "SOFT"
            or entry.values["reentry.mode"] == "ENFORCE"
            or policy["entry.reentry_enabled"]
        ):
            raise ValueError("STRATEGY_ENTRY_CONTROLS_UNSUPPORTED")
        depth = None
        if liquidity.values["mode"] != "OFF":
            depth = LiveDepth(connect, clock_ms=_clock)(state.snapshot["symbol"])
        observed = account(state, deployment, frame)
        verified = account.last_verified_account
        if verified is None:
            raise ValueError("TYPED_VERIFIED_CAPITAL_REQUIRED")
        with write() as conn:
            _lock(conn, scope.key)
            publish_capital_snapshot(
                lambda: nullcontext(conn),
                scope,
                account=verified.account,
                started=verified.started_at_ms,
                deadline=verified.valid_until_ms,
                observation_id=verified.observation_id,
            )
        quote = {
            **observed.leverage_proof["venue"],
            "environment": "SANDBOX",
            "source_host": "demo-fapi.binance.com",
        }
        cached.update(
            entry=entry.snapshot(),
            liquidity=liquidity.snapshot(),
            policy={key: policy[key] for key in POLICY_FIELDS},
            depth=depth,
            quote=quote,
        )
        return observed

    def execution(plan):
        return execution_context(
            plan,
            entry_controls=cached["entry"],
            liquidity_controls=cached["liquidity"],
            policy=cached["policy"],
            liquidity_evidence=cached["depth"],
            execution_quote=cached["quote"],
        )

    return CandidateProducer(
        connect,
        binding=binding,
        registry=config.entry.registry(),
        instance_id=config.entry.producer,
        source=source,
        market_reader=reader,
        account_reader=facts,
        execution_reader=execution,
        stop=stop,
        guard=guard,
        store_factory=MaintainedEntryStore,
        market_max_age_ms=min(
            90000, MarketPolicy.read(connect, "SANDBOX").context_max_age_ms
        ),
        market_refresh=BoundedMarketDemand(
            connect, binding=binding, guard=guard, stop=stop
        ),
    ), public


def typed_runtime_job(stop, config, source):
    """One finite job. Parent timeout remains the hard isolation boundary."""
    started, metrics, status = _diagnostic_tick(), {}, "FAILED"
    try:
        status = _run_typed_runtime_job(stop, config, source, metrics)
        return status
    finally:
        _job_diagnostic(metrics, source, status, started)


def _run_typed_runtime_job(stop, config, source, metrics):
    if (
        type(config) is not StrategyJobConfig
        or type(source) is not str
        or source not in {"quant", "tv_bridge", "s3"}
    ):
        raise ValueError("TYPED_STRATEGY_JOB_REQUIRED")
    if stop.is_set():
        return "STOPPED"
    from services.v2_managed_testnet import database

    factory = database()
    context = getattr(factory, "job_context", None)
    with context() if callable(context) else nullcontext(factory) as raw_connect:
        return _run_connected_typed_runtime_job(
            stop, config, source, metrics, _bounded_connect(raw_connect)
        )


def _run_connected_typed_runtime_job(stop, config, source, metrics, connect):
    from services.v2_managed_testnet import private_for
    from services.v2_strategy_market_reader import ClosedMarketReader
    from services.v2_strategy_signal_maintenance import (
        MaintainedEntryStore,
        SignalMaintenance,
        run_signal_maintenance,
    )

    spec, binding = config.entry, config.entry.binding
    # Source quotas only constrain consumption. Catalog scanning, maintenance,
    # dispatch and the parent process/stop fence keep their own existing bounds.
    batch_limit, batch_budget = next(
        (
            (limit, budget)
            for name, limit, budget in config.source_batches
            if name == source
        ),
        (spec.limit, spec.budget_ms),
    )
    guard = create_execution_guard(connect, **binding.guard_args)
    guard.preflight(scope=binding.scope)
    with _timed_stage(metrics, "maintenance_ms"):
        maintained = run_signal_maintenance(
            connect,
            binding=binding,
            producer=spec.producer,
            source=source,
            stop=stop,
            guard=guard,
            deployment_window=True,
        )
    maintenance_blocked = maintained.get("status") != "COMPLETED" or any(
        item.get("status") == "BLOCKED"
        for lane in ("signals", "cleanup")
        for item in maintained.get(lane, {}).values()
    )
    if source == "quant" and not stop.is_set():
        with _timed_stage(metrics, "scan_ms"):
            scan_catalog_cycle(
                connect,
                binding=binding,
                instance_id=spec.producer,
                guard=guard,
                stop=stop,
                limit=config.scan_limit,
                catalog_max_age_ms=MarketPolicy.read(
                    connect, "SANDBOX"
                ).catalog_max_age_seconds
                * 1000,
            )
    if not config.entries_enabled or stop.is_set():
        return (
            "STOPPED"
            if stop.is_set()
            else ("BLOCKED" if maintenance_blocked else "COMPLETED")
        )
    # Check current OPEN before decrypting or contacting any venue dependency.
    with entry_transaction(connect, binding=binding, guard=guard, stop=stop)():
        pass
    try:
        _configuration_preflight(connect, config)
    except Exception as exc:
        code = (
            "STRATEGY_PRODUCER_FROZEN_POLICY_MISMATCH"
            if type(exc) is ValueError
            and str(exc) == "STRATEGY_PRODUCER_FROZEN_POLICY_MISMATCH"
            else "STRATEGY_PRODUCER_CONFIG_UNAVAILABLE"
        )
        _batch_diagnostic(
            {
                "status": "BLOCKED",
                "diagnostics": {
                    "failures": [{"stage": "CONFIGURATION", "error_code": code}]
                },
            },
            source,
        )
        raise
    target = {
        "target_registry": binding.registry_id,
        "binding_version": binding.binding_version,
        "epoch": binding.epoch,
        "worker_token": binding.worker_token,
    }
    private = private_for(binding.tenant_id, target, binding.scope)
    client = _market_client()
    cache = None
    reader = None
    producer = None
    try:
        reader = ClosedMarketReader(client, clock_ms=_clock)
        if config.certified_market_cache:
            try:
                from services.v2_strategy_certified_market_reader import (
                    CertifiedMarketReader,
                )
                from v2_core.market_candle_certificates import CandleCertificates

                certificates = CandleCertificates(connect, "SANDBOX")
                cache = _CertifiedCachePort()
                reader = CertifiedMarketReader(
                    reader,
                    read_head=certificates.read_head,
                    cache=cache,
                    clock_ms=_clock,
                )
            except Exception:  # noqa: BLE001,S110 - optional acceleration cannot prevent entry/dispatch
                # Assignment only occurs after complete wrapper construction;
                # the original archive reader remains usable on any failure.
                pass
        producer, public = _real_producer(
            connect,
            config=config,
            source=source,
            stop=stop,
            guard=guard,
            reader=reader,
            private=private,
        )
        # A previous source may have exhausted its short account-lock retry
        # budget with an unchanged PREPARED order. Retry one before spending
        # this source's batch budget, while its original quote may still live.
        # One fair recovery selection cannot drain an expired backlog ahead of
        # the source, and every attempt retains the ordinary TTL/risk/CAS gate.
        with _timed_stage(metrics, "recovery_dispatch_ms"):
            runtime = _dispatch_runtime(
                connect,
                binding=binding,
                guard=guard,
                private=private,
                public=public,
                reader=reader,
                stop=stop,
            )
            dispatched = dispatch_prepared(
                connect,
                runtime=runtime,
                config=config,
                guard=guard,
                stop=stop,
                limit=1,
            )
        _dispatch_diagnostic(dispatched)
        if stop.is_set():
            return "STOPPED"
        with _timed_stage(metrics, "entry_ms"):
            result = run_entry_work(
                connect,
                binding=binding,
                registry=spec.registry(),
                producer=spec.producer,
                source=source,
                stop=stop,
                clock_ms=_clock,
                limit=batch_limit,
                budget_ms=batch_budget,
                history_page_size=spec.history_page_size,
                history_budget_ms=spec.history_budget_ms,
                guard=guard,
                deployment_window=True,
                candidate_producer=producer,
                stop_on_prepared=True,
                market_retry_every=config.quant_retry_every if source == "quant" else 0,
                history_recovery_every=(
                    config.s3_history_recovery_every if source == "s3" else 5
                ),
                rank_market_retry=config.quant_market_retry_rank and source == "quant",
                maintenance=SignalMaintenance(
                    connect,
                    binding=binding,
                    producer=spec.producer,
                    source=source,
                    stop=stop,
                    guard=guard,
                    deployment_window=True,
                ),
                store_factory=MaintainedEntryStore,
            )
        _history_diagnostic(result, source)
        _batch_diagnostic(result, source)
        if stop.is_set():
            return "STOPPED"
        preferred = tuple(
            identity
            for identity, outcome in result.get("signals", {}).items()
            if outcome == "PREPARED"
        )
        # Recovery already had its bounded turn. Only a newly prepared signal
        # needs a second pass; never spend another retry budget after a batch
        # that produced no order.
        if preferred:
            with _timed_stage(metrics, "dispatch_ms"):
                prepared = dispatch_prepared(
                    connect,
                    runtime=runtime,
                    config=config,
                    guard=guard,
                    stop=stop,
                    limit=1,
                    preferred_signals=preferred,
                )
            _dispatch_diagnostic(prepared)
            dispatched.update(prepared)
        if any(
            outcome not in {"ACKNOWLEDGED", "FILLED", "PARTIALLY_FILLED"}
            for outcome in dispatched.values()
        ):
            return "BLOCKED"
        return "BLOCKED" if maintenance_blocked else result["status"]
    finally:
        if producer is not None:
            try:
                metrics.update(
                    _bounded_metrics(
                        getattr(producer, "counters", None), _PRODUCER_METRIC_BOUNDS
                    )
                )
            except Exception:  # noqa: BLE001,S110 - diagnostics cannot replace an order result/error
                pass
        if config.certified_market_cache and reader is not None:
            try:
                metrics.update(
                    _bounded_metrics(
                        getattr(reader, "counters", None),
                        {"certified_hits": 1000, "certified_fallbacks": 1000},
                    )
                )
            except Exception:  # noqa: BLE001,S110 - metrics cannot override a dispatch outcome
                pass
        if cache is not None:
            try:
                cache.close()
            except Exception:  # noqa: BLE001,S110 - auxiliary cleanup cannot change an order outcome
                pass
        client.close()


def dispatch_prepared(
    connect, *, runtime, config, guard, stop, limit=5, preferred_signals=()
):
    """Dispatch one just-prepared receipt first, then bounded fair recovery.

    A signal hint is scheduling metadata, never an order identity or permission.
    Resolve it through this strategy consumer's durable INTENT receipt and the
    same scoped typed PREPARED/OPEN predicate as recovery. The original dispatch
    risk, generation, stop and submission-CAS checks remain authoritative.
    """
    from dataclasses import asdict

    from v2_core.strategy import StrategyScope

    if (
        type(config) is not StrategyJobConfig
        or not config.entries_enabled
        or type(limit) is not int
        or not 1 <= limit <= 10
    ):
        raise ValueError("TYPED_DISPATCH_ENABLED_REQUIRED")
    if type(preferred_signals) is not tuple or len(preferred_signals) > 1:
        raise ValueError("TYPED_DISPATCH_SIGNAL_HINT_INVALID")
    for identity in preferred_signals:
        try:
            if type(identity) is not str or str(UUID(identity)) != identity:
                raise ValueError("invalid identity")
        except (ValueError, AttributeError):
            raise ValueError("TYPED_DISPATCH_SIGNAL_HINT_INVALID") from None
    binding, consumer = config.entry.binding, config.entry.binding.scope
    if runtime.scope != consumer:
        raise ValueError("TYPED_DISPATCH_SCOPE_MISMATCH")
    write = entry_transaction(connect, binding=binding, guard=guard, stop=stop)
    key = binding.scope.key + ":" + config.entry.producer
    with write() as conn:
        rows = []
        if preferred_signals:
            strategy_scope = StrategyScope(
                **asdict(consumer), producer=config.entry.producer
            )
            rows = conn.execute(
                "SELECT o.order_id::text FROM v2_signal_receipts r "
                "JOIN v2_trade_intents i ON i.intent_id=r.intent_id AND i.signal_id=r.signal_id "
                "JOIN v2_orders o ON o.episode_id=i.intent_id "
                "JOIN v2_decision_evidence e ON e.evidence_ref=i.evidence_ref "
                "WHERE r.consumer=%s AND r.signal_id=%s AND r.outcome='INTENT' "
                "AND (i.exchange,i.account_id,i.environment,i.product)=(%s,%s,%s,%s) "
                "AND i.producer=%s AND e.snapshot ? 'strategy_plan' "
                "AND o.leg='OPEN' AND o.status='PREPARED' "
                "ORDER BY o.order_id LIMIT 1",
                (
                    strategy_scope.consumer,
                    preferred_signals[0],
                    *asdict(consumer).values(),
                    config.entry.producer,
                ),
            ).fetchall()
        # Do not put an unrelated expired order ahead of the newly frozen quote.
        # If no matching current preparation exists, the original persistent
        # fair scan still advances bounded historical recovery on this call.
        if not rows:
            cursor = conn.execute(
                "SELECT order_id FROM v2_strategy_dispatch_cursors WHERE consumer=%s",
                (key,),
            ).fetchone()
            after = cursor[0] if cursor else ""
            rows = conn.execute(
                "SELECT o.order_id::text FROM v2_orders o JOIN v2_trade_intents i ON i.intent_id=o.episode_id "
                "JOIN v2_decision_evidence e USING(evidence_ref) WHERE "
                "(i.exchange,i.account_id,i.environment,i.product)=(%s,%s,%s,%s) "
                "AND i.producer=%s AND e.snapshot ? 'strategy_plan' AND o.leg='OPEN' "
                "AND o.status='PREPARED' ORDER BY (o.order_id::text<=%s),o.order_id LIMIT %s",
                (*asdict(consumer).values(), config.entry.producer, after, limit),
            ).fetchall()
    results = {}
    # Only the runner's exact pre-CAS lock-busy outcome is retryable here.
    # Do not make a fresh quote wait behind the next source's whole batch.
    # The one shared wall budget covers this call, not each selected order;
    # every attempt re-enters the ordinary risk/TTL/fence/CAS checks. No DB
    # transaction or account protocol lock is held while waiting.
    retry_deadline = time.monotonic() + config.dispatch_busy_budget_ms / 1000
    busy_retries = 0
    for (order_id,) in rows:
        if stop.is_set():
            break
        with write() as conn:
            conn.execute(
                "INSERT INTO v2_strategy_dispatch_cursors(consumer,order_id) VALUES(%s,%s) "
                "ON CONFLICT(consumer) DO UPDATE SET order_id=EXCLUDED.order_id",
                (key, order_id),
            )
        try:
            results[order_id] = runtime.execution.dispatch(order_id)
            while (
                results[order_id] == "DEFERRED_ACCOUNT_PROTOCOL_BUSY"
                and not stop.is_set()
                and config.dispatch_busy_budget_ms > 0
            ):
                remaining = retry_deadline - time.monotonic()
                if remaining <= 0:
                    break
                if stop.wait(min(config.dispatch_busy_retry_ms / 1000, remaining)):
                    break
                if stop.is_set() or time.monotonic() >= retry_deadline:
                    break
                # Ownership may change during the interruptible wait. The
                # runner also checks the immutable decision expiry; an expired
                # order is cancelled, never renewed or blindly resubmitted.
                with write():
                    pass
                busy_retries += 1
                results[order_id] = runtime.execution.dispatch(order_id)
        except Exception:  # noqa: BLE001 - next job reconciles original identity, never blind POST
            results[order_id] = "RECONCILIATION_REQUIRED"
    if busy_retries:
        try:
            print(
                json.dumps(
                    {
                        "component": "typed-entry-busy-retry",
                        "retry_count": busy_retries,
                        "budget_ms": config.dispatch_busy_budget_ms,
                        "stopped": stop.is_set(),
                    },
                    separators=(",", ":"),
                ),
                flush=True,
            )
        except Exception:  # noqa: BLE001,S110 - diagnostics never control orders
            pass
    return results
