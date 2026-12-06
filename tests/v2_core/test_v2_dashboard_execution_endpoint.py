"""Execution diagnostics are independently bounded and never a write endpoint."""

import json
from contextlib import contextmanager

import pytest

from services.v2_dashboard import DashboardData, Handler


class Data:
    def execution_health(self):
        return {
            "schema": "execution-health-v1",
            "status": "WAITING",
            "execution_authorized": False,
        }

    def overview(self, *, include_funnel):
        assert include_funnel is False
        return {"trades": []}


def request(path, data=None):
    handler = Handler.__new__(Handler)
    handler.path, handler.data = path, data or Data()
    handler._send = lambda status, mime, body: (status, mime, body)
    return handler.do_GET()


def test_execution_diagnostics_have_separate_read_only_route():
    code, mime, body = request("/api/execution-health")
    assert code == 200 and mime == "application/json"
    assert json.loads(body) == Data().execution_health()
    assert not hasattr(Handler, "do_POST")


def test_busy_execution_diagnostics_cannot_occupy_all_overview_slots():
    slots = Handler._health_slots
    assert slots.acquire(blocking=False) and slots.acquire(blocking=False)
    try:
        code, _, body = request("/api/execution-health")
        assert code == 503
        assert json.loads(body) == {"error": "HEALTH_OBSERVATION_BUSY"}
        assert request("/api/overview")[0] == 200
        assert request("/")[0] == 200
    finally:
        slots.release()
        slots.release()
    assert request("/api/execution-health")[0] == 200


def test_failed_diagnostics_release_slot_and_do_not_leak_errors(caplog):
    class Broken(Data):
        def execution_health(self):
            raise ValueError("worker_token=private password=secret")

    code, _, body = request("/api/execution-health?token=private-query", Broken())
    assert code == 503 and json.loads(body) == {"error": "DATA_UNAVAILABLE"}
    assert '"route": "/api/execution-health"' in caplog.text
    assert "private" not in caplog.text and "password" not in caplog.text
    assert request("/api/execution-health")[0] == 200


@pytest.mark.parametrize("mode", ["LEGACY", "UNKNOWN", "MANAGEMENT_ONLY"])
def test_other_runtime_modes_never_borrow_typed_health(mode):
    def forbidden():
        pytest.fail("unconfirmed mode must not read typed evidence")

    result = DashboardData(forbidden, runtime_mode=mode).execution_health()
    assert result["status"] == "UNKNOWN"
    assert result["execution_account"] is None
    assert result["reason"] == "TYPED_RUNTIME_NOT_CONFIRMED"


def test_diagnostics_use_separate_read_only_snapshot(monkeypatch):
    import services.v2_dashboard as dashboard
    import services.v2_dashboard_execution_health as health

    statements = []

    class Connection:
        def execute(self, query):
            statements.append(query)

    connection = Connection()

    @contextmanager
    def connect():
        yield connection

    context = {"registry_id": "r", "epoch": 5, "account_id": "a"}
    expected = {"status": "UNKNOWN"}

    def observe(conn, **kwargs):
        assert conn is connection
        assert kwargs == {
            "context": context,
            "tenant_id": "tenant",
            "instance": "causal-trend-v1",
            "deadline_monotonic": 101.5,
        }
        return expected

    monkeypatch.setattr(health, "execution_health", observe)
    monkeypatch.setattr(dashboard.time, "monotonic", lambda: 100.0)
    data = DashboardData(connect, "tenant", runtime_mode="TYPED_STRATEGY")
    monkeypatch.setattr(data, "context", lambda conn: context)
    assert data.execution_health() == expected
    assert statements == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
        "SET LOCAL jit=off",
        "SET LOCAL max_parallel_workers_per_gather=0",
        "SET LOCAL statement_timeout='1500ms'",
        "SET LOCAL lock_timeout='75ms'",
    ]


def test_slow_context_does_not_restart_health_read_budget(monkeypatch):
    import services.v2_dashboard as dashboard
    import services.v2_dashboard_execution_health as health

    clock = [100.0]

    class Connection:
        def execute(self, query):
            pass

    @contextmanager
    def connect():
        yield Connection()

    monkeypatch.setattr(dashboard.time, "monotonic", lambda: clock[0])
    data = DashboardData(connect, "tenant", runtime_mode="TYPED_STRATEGY")

    def context(conn):
        clock[0] += 1.4
        return {"account_id": "a"}

    def observe(conn, **kwargs):
        assert kwargs["deadline_monotonic"] - clock[0] == pytest.approx(0.1)
        return {"status": "UNKNOWN"}

    monkeypatch.setattr(data, "context", context)
    monkeypatch.setattr(health, "execution_health", observe)
    assert data.execution_health() == {"status": "UNKNOWN"}
