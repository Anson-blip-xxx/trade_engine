"""The dashboard must not borrow legacy health for a typed execution account."""

import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_v2_execution_routes import add, case, database, routes, setup

from services.v2_dashboard import DashboardData
from v2_core.state import BusinessState, StateKey

__all__ = ["case", "database", "routes", "setup"]
ROOT = Path(__file__).resolve().parents[2]
NOW = 1800000000000


def scope(account="current"):
    return {
        "exchange": "BINANCE",
        "account_id": account,
        "environment": "SANDBOX",
        "product": "FUTURES",
    }


def payload(account="current", mode="TYPED_STRATEGY", **changes):
    value = {
        "account_scope": scope(account),
        "observed_at_ms": NOW,
        "active": [],
        "findings": {},
    }
    if mode == "TYPED_STRATEGY":
        value.update(
            runtime_mode=mode,
            execution_health="UNKNOWN",
            execution_authorized=False,
            typed_queue_observation="NOT_EVALUATED",
        )
    return value | changes


class Connection:
    def __init__(self, value):
        self.value, self.calls = value, []
        self.description = [
            SimpleNamespace(name=name) for name in ("account_id", "payload")
        ]

    def execute(self, query, parameters):
        self.calls.append((query, parameters))
        return self

    def fetchall(self):
        return [] if self.value is None else [("current", self.value)]


@pytest.mark.parametrize(
    "mode",
    [
        None,
        "",
        "UNKNOWN",
        "MANAGEMENT_ONLY",
        "MANAGEMENT_WITH_SETTLEMENT",
        "TYPED",
        "unknown",
    ],
)
def test_unconfirmed_mode_does_not_read_any_health_or_fallback(mode):
    conn = Connection(payload())
    result, observation = DashboardData(None, runtime_mode=mode)._health(
        conn, {"account_id": "current"}
    )
    assert result == [] and observation["status"] == "UNKNOWN"
    assert observation["reason"] == "RUNTIME_MODE_UNCONFIRMED" and conn.calls == []


@pytest.mark.parametrize(
    "mode,key,status",
    [("TYPED_STRATEGY", "typed-latest", "PARTIAL"), ("LEGACY", "latest", "CURRENT")],
)
def test_exact_scoped_checkpoint_and_truthful_observation(
    mode, key, status, monkeypatch
):
    monkeypatch.setattr(time, "time_ns", lambda: NOW * 1000000)
    conn = Connection(payload(mode=mode))
    result, observation = DashboardData(None, runtime_mode=mode)._health(
        conn, {"account_id": "current"}
    )
    assert len(result) == 1 and observation["status"] == status
    assert observation["execution_health"] == "UNKNOWN"
    query, params = conn.calls[0]
    assert params == (
        StateKey(**scope(), namespace="trading-health-v1", key=key).identity,
        "current",
        key,
    )
    assert (
        "state_id=%s" in query and "account_id=%s" in query and "health_key=%s" in query
    )
    assert "ORDER BY" not in query and "history" not in query


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"account_scope": scope("other")}, "HEALTH_SCOPE_INVALID"),
        ({"runtime_mode": "LEGACY"}, "HEALTH_MODE_INVALID"),
        ({"observed_at_ms": NOW - 60001}, "HEALTH_EVIDENCE_STALE"),
        ({"observed_at_ms": NOW + 5001}, "HEALTH_EVIDENCE_STALE"),
        ({"observed_at_ms": True}, "HEALTH_EVIDENCE_STALE"),
        ({"observed_at_ms": str(NOW)}, "HEALTH_EVIDENCE_STALE"),
    ],
)
def test_invalid_or_stale_typed_observation_never_falls_back(
    change, reason, monkeypatch
):
    monkeypatch.setattr(time, "time_ns", lambda: NOW * 1000000)
    conn = Connection(payload(**change))
    rows, observation = DashboardData(None, runtime_mode="TYPED_STRATEGY")._health(
        conn, {"account_id": "current"}
    )
    assert rows == [] and observation["reason"] == reason
    assert observation["status"] == "UNKNOWN" and len(conn.calls) == 1


def test_no_confirmed_account_does_not_query_other_accounts():
    conn = Connection(payload())
    rows, observation = DashboardData(None, runtime_mode="TYPED_STRATEGY")._health(
        conn, None
    )
    assert rows == [] and observation["reason"] == "EXECUTION_ACCOUNT_UNCONFIRMED"
    assert conn.calls == []


@pytest.fixture
def routed(routes):
    _, console = routes
    registries = [
        add(console, alias=name)["registry_id"] for name in ("First", "Second")
    ]
    with console.connect() as conn:
        accounts = [
            conn.execute(
                "SELECT account_id FROM v2_tenant_accounts WHERE registry_id=%s",
                (registry,),
            ).fetchone()[0]
            for registry in registries
        ]
        conn.execute(
            "INSERT INTO v2_execution_routes(tenant_id,environment,epoch,target_registry,binding_version,phase,worker_token) "
            "VALUES(%s,'SANDBOX',1,%s,1,'ACTIVE',%s)",
            (console.tenant, registries[0], str(uuid4())),
        )
    return console, registries, accounts


def save(console, account, *, mode="TYPED_STRATEGY", **changes):
    key = StateKey(
        **scope(account),
        namespace="trading-health-v1",
        key="typed-latest" if mode == "TYPED_STRATEGY" else "latest",
    )
    BusinessState(console.connect).change(
        key,
        expected_version=0,
        request_key=str(uuid4()),
        reason="QA",
        payload=payload(
            account, mode, observed_at_ms=time.time_ns() // 1000000, **changes
        ),
    )
    return key


def test_pg_newer_legacy_record_cannot_override_typed_source(routed):
    console, _, accounts = routed
    save(console, accounts[0], findings={"SETTLEMENT_OVERDUE": {"count": 1}})
    save(console, accounts[0], mode="LEGACY", active=["SIGNAL_CONSUMPTION_LAG"])
    report = DashboardData(
        console.connect, console.tenant, runtime_mode="TYPED_STRATEGY"
    ).overview(include_funnel=False)
    assert len(report["health"]) == 1
    assert report["health"][0]["payload"]["findings"] == {
        "SETTLEMENT_OVERDUE": {"count": 1}
    }
    assert report["health"][0]["payload"]["active"] == []
    assert report["health_observation"]["status"] == "PARTIAL"
    assert report["health_observation"]["execution_health"] == "UNKNOWN"


@pytest.mark.parametrize("offset", [None, -61000, 6000])
def test_pg_missing_stale_or_future_typed_cannot_borrow_legacy_green(routed, offset):
    console, _, accounts = routed
    save(console, accounts[0], mode="LEGACY")
    if offset is not None:
        key = StateKey(
            **scope(accounts[0]), namespace="trading-health-v1", key="typed-latest"
        )
        BusinessState(console.connect).change(
            key,
            expected_version=0,
            request_key=str(uuid4()),
            reason="QA",
            payload=payload(
                accounts[0], observed_at_ms=time.time_ns() // 1000000 + offset
            ),
        )
    report = DashboardData(
        console.connect, console.tenant, runtime_mode="TYPED_STRATEGY"
    ).overview(include_funnel=False)
    assert report["health"] == []
    assert report["health_observation"]["status"] == "UNKNOWN"
    assert report["health_observation"]["source_key"] == "typed-latest"


def test_pg_actual_account_switch_does_not_borrow_old_or_requested_account(routed):
    console, registries, accounts = routed
    save(console, accounts[0])
    save(console, accounts[1], mode="LEGACY", active=["SIGNAL_CONSUMPTION_LAG"])
    data = DashboardData(console.connect, console.tenant, runtime_mode="TYPED_STRATEGY")
    assert data.overview(include_funnel=False)["health"][0]["account_id"] == accounts[0]
    with console.connect() as conn:
        conn.execute(
            "UPDATE v2_execution_routes SET target_registry=%s,epoch=2 WHERE tenant_id=%s",
            (registries[1], console.tenant),
        )
    assert data.overview(include_funnel=False)["health"] == []
    save(console, accounts[1])
    report = data.overview(include_funnel=False)
    assert [item["account_id"] for item in report["health"]] == [accounts[1]]


def test_pg_explicit_legacy_mode_uses_only_legacy_and_default_is_unknown(routed):
    console, _, accounts = routed
    save(console, accounts[0], mode="LEGACY", active=["SETTLEMENT_OVERDUE"])
    save(console, accounts[0])
    legacy = DashboardData(
        console.connect, console.tenant, runtime_mode="LEGACY"
    ).overview(include_funnel=False)
    assert legacy["health"][0]["payload"]["active"] == ["SETTLEMENT_OVERDUE"]
    assert legacy["health_observation"]["status"] == "CURRENT"
    unknown = DashboardData(console.connect, console.tenant).overview(
        include_funnel=False
    )
    assert (
        unknown["health"] == [] and unknown["health_observation"]["status"] == "UNKNOWN"
    )


def test_pg_view_migration_is_idempotent_and_exact_pk_plan_has_no_history(routed):
    console, _, accounts = routed
    key = save(console, accounts[0])
    with console.connect() as conn:
        migration = (ROOT / "db/postgres_v2_health_dashboard.sql").read_text()
        conn.execute(migration)
        conn.execute(migration)
        conn.execute("SET LOCAL enable_seqscan=off")
        plan = "\n".join(
            row[0]
            for row in conn.execute(
                "EXPLAIN SELECT account_id,payload FROM v2_business_health_dashboard WHERE state_id=%s AND account_id=%s AND health_key=%s",
                (key.identity, accounts[0], key.key),
            )
        )
        assert "v2_business_state_pkey" in plan and "Index Cond" in plan
        assert "v2_state_history" not in plan and "Aggregate" not in plan


def test_browser_typed_partial_unknown_and_legacy_health_are_not_conflated():
    result = subprocess.run(
        [
            "node",
            "-e",
            r"""
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const nodes={},get=id=>nodes[id] ||= {addEventListener(){},classList:{remove(){}},setAttribute(){}};
const sandbox={document:{getElementById:get,querySelectorAll:()=>[],addEventListener(){}},
 window:{addEventListener(){}},fetch:()=>new Promise(()=>{}),setInterval(){},AbortController,setTimeout(){},clearTimeout(){}};
vm.createContext(sandbox);vm.runInContext(fs.readFileSync(process.argv[1],'utf8'),sandbox);
const show=data=>{sandbox.data=data;vm.runInContext('renderHealth(data)',sandbox);};
const row={account_id:'current',payload:{observed_at_ms:Date.now(),active:[],findings:{}}};
show({health:[row],health_observation:{status:'CURRENT',runtime_mode:'LEGACY'}});
assert.match(nodes['health-status'].textContent,/未发现超时异常/);
show({health:[row],health_observation:{status:'PARTIAL',runtime_mode:'TYPED_STRATEGY'}});
assert.match(nodes['health-status'].textContent,/开仓链路仍待核验/);
assert.match(nodes['health-list'].innerHTML,/不使用旧策略健康记录补齐/);
assert.doesNotMatch(nodes['health-list'].innerHTML,/本次检查未发现超时异常/);
show({health:[],health_observation:{status:'UNKNOWN',reason:'HEALTH_EVIDENCE_MISSING'}});
assert.match(nodes['health-status'].textContent,/未知/);
assert.match(nodes['health-list'].innerHTML,/HEALTH_EVIDENCE_MISSING/);
row.payload.runtime_mode='TYPED_STRATEGY';show({health:[row]});
assert.match(nodes['health-status'].textContent,/待核验/);
row.payload.active=['SETTLEMENT_OVERDUE'];show({health:[row],health_observation:{status:'PARTIAL'}});
assert.match(nodes['health-status'].textContent,/待处理/);
assert.match(nodes['health-list'].innerHTML,/平仓后结算超时/);
""",
            str(ROOT / "web/v2_dashboard/app.js"),
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr
