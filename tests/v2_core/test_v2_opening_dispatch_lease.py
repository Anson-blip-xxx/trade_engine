"""Account contention before CAS must defer, never kill a fresh opening.

Pure protocol boundaries plus explicitly isolated PG/real job-pool coverage.
No production credentials or exchange calls exist in this module.
"""

from contextlib import contextmanager
from copy import deepcopy
from types import SimpleNamespace

import pytest
from test_v2_job_connections import pg_factory
from test_v2_opening_diagnostics import opening
from test_v2_venue_readiness import REF, SCOPE
from test_v2_venue_readiness import case as case_fixture

from tests.support.v2_admission import database as database_fixture
from v2_core.errors import SubmissionNotSent
from v2_core.session_lock import session_advisory_lock

database = database_fixture
case = case_fixture
__all__ = ["case", "database", "opening"]


def test_busy_preserves_prepared_and_next_attempt_uses_same_identity(
    opening, monkeypatch
):
    module, _, runner, order, calls, events = opening
    acquired, held = False, False
    lock_calls = []

    @contextmanager
    def account_lock(_connect, key):
        nonlocal held
        lock_calls.append(key)
        held = acquired
        try:
            yield acquired
        finally:
            held = False

    monkeypatch.setattr(module, "session_advisory_lock", account_lock)
    before = deepcopy(order)
    assert runner.dispatch(order["order_id"]) == "DEFERRED_ACCOUNT_PROTOCOL_BUSY"
    assert order == before and calls == [] and events == []
    acquired = True

    def apply(identity, observation):
        assert not held  # Applying a venue response follows confirmed unlock.
        assert identity == before["order_id"] and observation == "sent"
        return "ACKNOWLEDGED"

    runner._apply = apply
    assert runner.dispatch(order["order_id"]) == "ACKNOWLEDGED"
    assert [event["status"] for event in events] == ["SUBMITTING"]
    assert calls.count("submit") == 1 and len(lock_calls) == 2


@pytest.mark.parametrize(
    "terminal",
    ["SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "FILLED", "REJECTED", "CANCELLED"],
)
def test_nonprepared_is_recovery_only_and_never_requests_lease(
    opening, monkeypatch, terminal
):
    module, _, runner, order, calls, events = opening
    order["status"] = terminal
    runner.recover = lambda identity: (identity, "QUERY_ONLY")
    monkeypatch.setattr(
        module, "session_advisory_lock", lambda *_: pytest.fail("no new lease")
    )
    assert runner.dispatch(order["order_id"]) == (order["order_id"], "QUERY_ONLY")
    assert calls == [] and events == []


def test_expired_or_risk_denied_prepared_can_terminate_even_while_account_busy(
    opening, monkeypatch
):
    module, _, runner, order, calls, events = opening
    runner.risk_check = lambda _: False
    monkeypatch.setattr(
        module,
        "session_advisory_lock",
        lambda *_: pytest.fail("risk denial needs no lease"),
    )
    assert runner.dispatch(order["order_id"]) == "DENIED"
    assert [event["status"] for event in events] == ["CANCELLED"] and calls == []


def test_acquisition_failure_is_redacted_before_cas_and_never_terminal(
    opening, monkeypatch
):
    module, _, runner, order, calls, events = opening

    def fail(*_):
        raise RuntimeError("secret connection detail")

    monkeypatch.setattr(module, "session_advisory_lock", fail)
    with pytest.raises(SubmissionNotSent) as error:
        runner.dispatch(order["order_id"])
    assert error.value.stage == "ACCOUNT_LOCK"
    assert error.value.code == "PRE_SUBMIT_FAILED"
    assert "secret" not in str(error.value)
    assert events == [] and calls == []


@pytest.mark.parametrize("failure", ["lost_cas", "commit_unknown", "fenced"])
def test_cas_failure_does_not_call_bound_transport_or_reset_identity(opening, failure):
    _, _, runner, order, calls, events = opening

    def transition(*_, **event):
        events.append(event)
        if failure == "lost_cas":
            return False
        raise ValueError("guard lost" if failure == "fenced" else "commit unknown")

    runner.orders.transition = transition
    if failure == "lost_cas":
        assert runner.dispatch(order["order_id"]) == "RACE_LOST"
    else:
        with pytest.raises(ValueError):
            runner.dispatch(order["order_id"])
    assert [event["status"] for event in events] == ["SUBMITTING"] and calls == []


def test_lease_port_is_exact_snapshot_single_use_and_expires(opening):
    _, gate, _, order, calls, _ = opening
    with gate.prepared_dispatch_lease(order) as submit:
        with pytest.raises(SubmissionNotSent, match="EXECUTION_FENCED"):
            submit({**order, "quantity": "2"})
        assert submit(deepcopy(order)) == "sent"
        with pytest.raises(SubmissionNotSent, match="EXECUTION_FENCED"):
            submit(order)
    with pytest.raises(SubmissionNotSent, match="EXECUTION_FENCED"):
        submit(order)
    assert calls.count("submit") == 1


def test_disabled_gate_cannot_use_a_previously_bound_callable(opening):
    _, gate, _, order, calls, _ = opening
    with gate.prepared_dispatch_lease(order) as submit:
        gate.enabled = False
        with pytest.raises(SubmissionNotSent, match="EXECUTION_FENCED"):
            submit(order)
    assert calls == []


@pytest.mark.parametrize("kind", ["transport", "unlock"])
def test_post_cas_transport_or_unlock_failure_stays_unknown(opening, monkeypatch, kind):
    module, gate, runner, order, calls, events = opening

    @contextmanager
    def release_failure(*_):
        yield True
        raise RuntimeError("release uncertain")

    def transport_failure(_):
        calls.append("submit")
        raise TimeoutError("transport uncertain")

    if kind == "unlock":
        monkeypatch.setattr(module, "session_advisory_lock", release_failure)
    else:
        gate.submit = transport_failure
    runner._apply = lambda *_: pytest.fail("cannot apply before confirmed release")
    assert runner.dispatch(order["order_id"]) == "UNKNOWN"
    assert calls.count("submit") == 1
    assert [event["status"] for event in events] == ["SUBMITTING", "UNKNOWN"]
    assert "submission_sent" not in events[-1]["evidence"]


def test_direct_call_preserves_old_busy_rejection_contract(opening, monkeypatch):
    module, gate, _, order, calls, _ = opening

    @contextmanager
    def busy(*_):
        yield False

    monkeypatch.setattr(module, "session_advisory_lock", busy)
    with pytest.raises(SubmissionNotSent) as error:
        gate(order)
    assert error.value.code == "ACCOUNT_PROTOCOL_BUSY" and calls == []


@pytest.mark.parametrize("release", ["false", "raise"])
def test_precise_not_sent_and_unlock_failure_keeps_no_post_evidence(
    opening, monkeypatch, release
):
    module, gate, runner, order, calls, events = opening

    class Owner:
        closed = False

        def execute(self, statement, *_):
            if "pg_advisory_unlock(" in statement:
                if release == "raise":
                    raise RuntimeError("private unlock error")
                return SimpleNamespace(fetchone=lambda: (False,))
            return SimpleNamespace(fetchone=lambda: (True,))

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            self.closed = True

    owner = Owner()

    @contextmanager
    def raw_connect():
        yield owner

    def denied(*_):
        raise SubmissionNotSent("QUOTA_DENIED")

    # Exercise the real session-lock helper's documented body-error priority.
    monkeypatch.setattr(module, "session_advisory_lock", session_advisory_lock)
    gate._lock_connect = raw_connect
    gate.configure = denied
    assert runner.dispatch(order["order_id"]) == "REJECTED"
    assert owner.closed and "submit" not in calls
    assert events[-1]["evidence"]["submission_sent"] is False
    assert events[-1]["evidence"]["reason"] == "QUOTA_DENIED"
    assert "private" not in repr(events)


def test_close_keeps_existing_reduce_only_path_without_opening_lease(
    opening, monkeypatch
):
    module, gate, runner, order, calls, events = opening
    order.update(leg="CLOSE", reduce_only=True)
    gate.reduce_only_enabled = True
    monkeypatch.setattr(
        module,
        "session_advisory_lock",
        lambda *_: pytest.fail("CLOSE does not acquire opening lock"),
    )
    runner._apply = lambda *_: "ACKNOWLEDGED"
    assert runner.dispatch(order["order_id"]) == "ACKNOWLEDGED"
    assert calls == ["submit"] and [e["status"] for e in events] == ["SUBMITTING"]


@pytest.mark.parametrize("pooled", [False, True])
def test_pg_busy_then_same_identity_dispatch_and_explicit_unlock(
    database, case, pooled
):
    _data, identity, venue, gate, runner, sent = case
    pool = pg_factory(database, max_connections=4) if pooled else None
    connect = pool or database
    try:
        gate.connect = connect
        gate._lock_connect = connect
        runner._connect = runner.orders._connect = connect
        original_submit = gate.submit
        observed_backends = []

        def guarded_submit(snapshot):
            # Real nested route/permit-shaped leases remain distinct from the
            # account owner and are within the production four-socket bound.
            with connect() as route, connect() as permit:
                pids = (route.info.backend_pid, permit.info.backend_pid)
                assert pids[0] != pids[1]
                observed_backends.append(pids)
                return original_submit(snapshot)

        gate.submit = guarded_submit
        with session_advisory_lock(
            database, "testnet-protocol-account:" + SCOPE.key
        ) as held:
            assert held
            assert runner.dispatch(identity) == "DEFERRED_ACCOUNT_PROTOCOL_BUSY"
            assert runner.snapshot(identity)["status"] == "PREPARED"
            assert runner.snapshot(identity)["version"] == 1
            assert sent == [] and venue.calls == []
            with database() as conn:
                assert conn.execute(
                    "SELECT status FROM v2_order_events WHERE order_id=%s ORDER BY version",
                    (identity,),
                ).fetchall() == [("PREPARED",)]
        assert runner.dispatch(identity) == "ACKNOWLEDGED"
        assert len(sent) == len(observed_backends) == 1
        with session_advisory_lock(
            database, "testnet-protocol-account:" + SCOPE.key
        ) as held:
            assert held
        # Acknowledged recovery cannot resubmit even if the query is unavailable.
        assert runner.dispatch(identity) == "UNKNOWN" and len(sent) == 1
    finally:
        if pool is not None:
            pool.close()


def test_pg_wait_cannot_extend_original_deadline(database, case):
    _, identity, venue, gate, runner, sent = case
    with session_advisory_lock(
        database, "testnet-protocol-account:" + SCOPE.key
    ) as held:
        assert held
        assert runner.dispatch(identity) == "DEFERRED_ACCOUNT_PROTOCOL_BUSY"
    gate.readiness.clock = lambda: 11000
    gate.readiness.inventory.clock_ms = lambda: 11000
    gate.reference = lambda _: {**REF, "observed_at_ms": 11000}
    assert runner.dispatch(identity) == "REJECTED"
    assert sent == []
    # This is a fresh read, not a reuse of the earlier busy attempt's proof.
    assert venue.calls
    with database() as conn:
        proof = conn.execute(
            "SELECT payload FROM v2_business_state "
            "WHERE scope->>'namespace'='opening-readiness-v1' "
            "AND scope->>'key'=%s",
            (identity,),
        ).fetchone()[0]
    assert "ENTRY_DECISION_EXPIRED" in proof["blockers"]
    assert proof["deadline_ms"] == 11000


def test_pg_no_lock_factory_falls_back_to_current_connect(case):
    _, _, _, gate, _, _ = case
    replacement = lambda: None
    gate.connect = replacement
    assert gate.lock_connect is replacement
