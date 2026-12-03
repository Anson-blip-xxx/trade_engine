"""Existing exposure is a candidate wait, not authorization or lane failure.

Pure boundary checks and disposable-PG integration; no live venue requests.
"""

import json
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_strategy_candidate_producer as producer_module
from services import v2_strategy_runtime_job as runtime
from services.v2_execution_guard import create_execution_guard
from services.v2_strategy_account_facts import _positions
from services.v2_strategy_entry_job import _expected_candidate_wait, run_entry_work
from services.v2_strategy_market_reader import ClosedMarketBars
from tests.v2_core import test_v2_strategy_deployment_execution as financial
from tests.v2_core.test_v2_strategy_candidate_producer import (
    ROOT,
    database,
    fenced,
    now,
    scene,
)
from tests.v2_core.test_v2_strategy_market_demand import NOW, producer_scene
from tests.v2_core.test_v2_strategy_runtime_job import job_case
from tests.v2_core.test_v2_typed_prepared_dispatch import configured_from
from v2_core.evidence import canonical
from v2_core.scheduling import candidate_wait_reason, typed_candidate_wait
from v2_core.shared_market import Catalog
from v2_core.signals import Signals

__all__ = ["database", "fenced", "job_case"]

REASON = "STRATEGY_FACTS_EXISTING_POSITION"


class SimilarValueError(ValueError):
    pass


def raise_error(error):
    def fail(*_args, **_kwargs):
        raise error

    return fail


def waiting():
    return {
        "status": "DEFERRED",
        "observation": "POSITION_WAIT",
        "reason": REASON,
        "execution_authorized": False,
    }


def account_boundary(monkeypatch, error):
    """Exercise real prepare ordering up to its account port, no DB/facts IO."""
    producer, calls, _ = producer_scene(monkeypatch, ValueError("unused"))
    producer.market.read_latest = lambda target, **_kw: ClosedMarketBars(
        target,
        "SANDBOX",
        NOW,
        NOW,
        json.dumps(
            [
                {
                    "t": NOW - 60000,
                    "o": "1",
                    "h": "1",
                    "l": "1",
                    "c": "1",
                    "v": "1",
                    "tbv": ".5",
                }
            ]
        ),
    )
    monkeypatch.setattr(
        producer_module,
        "build_candidate",
        lambda *_a, **_kw: SimpleNamespace(status="CANDIDATE"),
    )
    producer.account = raise_error(error)
    producer.execution = lambda *_: pytest.fail("refused account reached execution")
    producer._freeze = lambda *_: pytest.fail("refused account froze a candidate")
    return producer, calls


def test_exact_native_account_refusal_is_explicit_unfrozen_wait(monkeypatch):
    producer, _ = account_boundary(monkeypatch, ValueError(REASON))
    identity = str(uuid4())
    assert producer.prepare(identity) == {**waiting(), "signal_id": identity}
    assert candidate_wait_reason(ValueError(REASON), stage="CONSUME") is None


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError(REASON),
        TimeoutError(REASON),
        PermissionError(REASON),
        SimilarValueError(REASON),
        ValueError("STRATEGY_FACTS_ACCOUNT_PERMISSION_REQUIRED"),
        ValueError(REASON + "_OTHER"),
    ],
)
def test_other_account_errors_keep_original_exception(monkeypatch, error):
    producer, _ = account_boundary(monkeypatch, error)
    with pytest.raises(type(error)) as caught:
        producer.prepare(str(uuid4()))
    assert caught.value is error


@pytest.mark.parametrize("stage", ["market", "state", "builder"])
def test_matching_text_from_other_stage_is_not_position_wait(monkeypatch, stage):
    producer, _ = account_boundary(monkeypatch, ValueError(REASON))
    error = ValueError(REASON)
    if stage == "market":
        producer.market.read_latest = raise_error(error)
    elif stage == "state":
        producer._state = raise_error(error)
    else:
        monkeypatch.setattr(producer_module, "build_candidate", raise_error(error))
    with pytest.raises(ValueError) as caught:
        producer.prepare(str(uuid4()))
    assert caught.value is error


@pytest.mark.parametrize(
    "change",
    [
        {"execution_authorized": True},
        {"execution_authorized": 0},
        {"execution_authorized": None},
        {"observation": "NO_SETUP"},
        {"reason": "STRATEGY_FACTS_ACCOUNT_PERMISSION_REQUIRED"},
        {"status": "PREPARED"},
    ],
)
def test_only_exact_non_authorizing_wait_is_expected(change):
    assert _expected_candidate_wait(waiting()) == REASON
    assert _expected_candidate_wait({**waiting(), **change}) is None


def test_fixed_wait_is_visible_without_sensitive_identity_or_failure(capsys):
    observation = typed_candidate_wait(waiting())
    assert observation == {
        "stage": "CANDIDATE",
        "category": "POSITION_WAIT",
        "observation": "POSITION_WAIT",
        "reason": REASON,
        "task_code": "TYPED_WAIT_POSITION_WAIT_" + REASON,
    }
    runtime._batch_diagnostic(
        {
            "status": "COMPLETED",
            "signals": {"sensitive-identity": "DEFERRED"},
            "diagnostics": {
                "typed_candidate_waits": [
                    {"signal_id": "sensitive-identity", **observation}
                ],
                "failures": [],
            },
        },
        "s3",
    )
    text = capsys.readouterr().out
    assert "sensitive" not in text
    report = json.loads(text)
    assert report["failure_counts"] == []
    assert report["wait_counts"] == [
        {key: value for key, value in observation.items() if key != "task_code"}
        | {"count": 1}
    ]


def test_expected_candidate_wait_still_dispatches_original_prepared_order(job_case):
    job_case.entry_result = {
        "status": "COMPLETED",
        "signals": {"waiting": "DEFERRED"},
        "diagnostics": {"typed_candidate_waits": [typed_candidate_wait(waiting())]},
    }
    job_case.dispatch_results = {"existing-prepared-order": "ACKNOWLEDGED"}
    assert (
        runtime.typed_runtime_job(job_case.stop, job_case.config, "s3") == "COMPLETED"
    )
    assert "DISPATCH" in job_case.db.events


def run_pg(fenced, selected, **changes):
    return run_entry_work(
        fenced.admin,
        **{
            "binding": selected.binding,
            "registry": financial.REGISTRY,
            "producer": selected.deployment.instance_id,
            "source": selected.producer.source,
            "stop": Event(),
            "clock_ms": financial.now,
            "candidate_producer": selected.producer,
            **changes,
        },
    )


def assert_no_candidate_or_order(fenced, selected, identity):
    with fenced.admin() as conn:
        for table in (
            "v2_strategy_entry_candidates",
            "v2_strategy_decisions",
            "v2_signal_receipts",
        ):
            assert conn.execute(
                f"SELECT count(*) FROM {table} WHERE consumer=%s AND signal_id=%s",
                (selected.deployment.consumer, identity),
            ).fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM v2_trade_intents WHERE signal_id=%s", (identity,)
        ).fetchone() == (0,)


@pytest.mark.parametrize("already_prepared", [False, True])
def test_pg_position_wait_leaves_other_symbol_and_original_dispatch_independent(
    fenced, monkeypatch, already_prepared
):
    selected = scene(fenced)
    producer = selected.producer
    Catalog(fenced.admin, "SANDBOX", lambda: now(fenced.admin)).save(
        {"symbols": [selected.catalog, {**selected.catalog, "symbol": "ETHUSDT"}]}
    )
    other = Signals(fenced.admin).admit(
        source=producer.source,
        environment="SANDBOX",
        request_key=str(uuid4()),
        snapshot={**selected.snapshot, "symbol": "ETHUSDT"},
    )
    original_account = producer.account

    def account(state, deployment, frame):
        # Use the real read-only position validator, not a synthesized result.
        _positions(
            [{"symbol": "BTCUSDT", "positionSide": "BOTH", "positionAmt": "1"}],
            frame.symbol,
        )
        facts = original_account(state, deployment, frame)
        proof = facts.leverage_proof
        proof["venue"]["symbol"] = frame.symbol
        return replace(facts, symbol=frame.symbol, leverage_proof_json=canonical(proof))

    producer.account = account
    if already_prepared:
        assert producer.prepare(other)["status"] == "FROZEN"
        previous = run_pg(fenced, selected, candidate_producer=None)
        assert previous["signals"][other] == "PREPARED"
        with fenced.admin() as conn:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp() "
                "WHERE consumer=%s AND signal_id=%s",
                (selected.deployment.consumer, selected.identity),
            )
    outcome = run_pg(fenced, selected)
    assert outcome["status"] == "COMPLETED", outcome
    assert outcome["signals"][selected.identity] == "DEFERRED"
    assert outcome["expected_waits"] == {selected.identity: REASON}
    assert outcome["trading_health"] == "NOT_EVALUATED"
    assert outcome["execution_authorized"] is False
    assert not outcome["diagnostics"]["failures"]
    if not already_prepared:
        assert outcome["signals"][other] == "PREPARED"
    assert_no_candidate_or_order(fenced, selected, selected.identity)
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT completed_at,lease_token,error_code FROM v2_strategy_tasks "
            "WHERE consumer=%s AND signal_id=%s",
            (selected.deployment.consumer, selected.identity),
        ).fetchone() == (None, None, "TYPED_WAIT_POSITION_WAIT_" + REASON)
        order = conn.execute(
            "SELECT o.order_id::text,o.status FROM v2_signal_receipts r "
            "JOIN v2_orders o ON o.episode_id=r.intent_id "
            "WHERE r.consumer=%s AND r.signal_id=%s",
            (selected.deployment.consumer, other),
        ).fetchone()
        assert order is not None and order[1] == "PREPARED"
        assert conn.execute("SELECT count(*) FROM v2_orders").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM v2_fills").fetchone() == (0,)
        conn.execute(
            (ROOT / "db/migrations/20261126_strategy_dispatch_cursors.sql").read_text()
        )
    seen = []
    execution = SimpleNamespace(
        scope=selected.binding.scope,
        execution=SimpleNamespace(
            dispatch=lambda order_id: seen.append(order_id) or "ACKNOWLEDGED"
        ),
    )
    assert runtime.dispatch_prepared(
        fenced.admin,
        runtime=execution,
        config=configured_from(selected, monkeypatch),
        guard=create_execution_guard(fenced.admin, **selected.binding.guard_args),
        stop=Event(),
        limit=1,
    ) == {order[0]: "ACKNOWLEDGED"}
    assert seen == [order[0]]  # Selector acceptance only; fake venue, not a fill.
    assert_no_candidate_or_order(fenced, selected, selected.identity)


@pytest.mark.parametrize(
    "stage,error",
    [
        ("account", TimeoutError(REASON)),
        ("account", SimilarValueError(REASON)),
        ("account", ValueError("STRATEGY_FACTS_ACCOUNT_PERMISSION_REQUIRED")),
        ("market", ValueError(REASON)),
        ("execution", ValueError(REASON)),
    ],
)
def test_pg_other_failures_are_not_a_completed_position_wait(fenced, stage, error):
    selected = scene(fenced)
    if stage == "market":
        selected.producer.market.read_latest = raise_error(error)
    else:
        setattr(selected.producer, stage, raise_error(error))
    result = run_pg(fenced, selected)
    assert result["status"] == "BLOCKED"
    assert result["signals"] == {selected.identity: "UNAVAILABLE"}
    assert not result["expected_waits"]
    assert result["diagnostics"]["failures"][0]["stage"] == "CONSUME"
    assert_no_candidate_or_order(fenced, selected, selected.identity)
    with fenced.admin() as conn:
        assert conn.execute("SELECT count(*) FROM v2_orders").fetchone() == (0,)
