"""Typed dashboard identity, bounded signal observations and honest rendering."""

import json
import subprocess
import time
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from test_v2_strategy_deployment import binding, publish
from test_v2_strategy_entry_store import entry_database

from services import v2_dashboard as dashboard
from services.v2_dashboard_signals import (
    bounded_funnel,
    consumers_for,
    observe_signals,
    registered_producers,
    signal_state,
)
from services.v2_performance_reporting import performance
from tests.support.v2_admission import database, intent
from v2_core.intents import IntentStore

__all__ = ["database", "entry_database"]
ROOT = Path(__file__).resolve().parents[2]


def state(**changes):
    return signal_state(
        **{
            "receipt": None,
            "task": None,
            "candidate": False,
            "orders": [],
            "expiry_ms": 2000,
            "now_ms": 1000,
            "scoped": True,
            **changes,
        }
    )


@pytest.mark.parametrize(
    "task,expected",
    [
        (None, "UNCLAIMED"),
        ({"attempts": 0}, "UNCLAIMED"),
        (
            {"attempts": 1, "error_code": "TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED"},
            "EVALUATED_WAIT",
        ),
        ({"attempts": 2, "error_code": "CANDLE_ARCHIVE_STALE"}, "RETRY_ERROR"),
        (
            {"attempts": 2, "error_code": "TYPED_WAIT_DATA_MISSING_ZERO_ATR"},
            "RETRY_ERROR",
        ),
        ({"attempts": 1}, "ATTEMPTED"),
        ({"attempts": 1, "lease_until_ms": 1001}, "PROCESSING"),
    ],
)
def test_attempts_and_expected_waits_are_not_receipts_or_fills(task, expected):
    result = state(task=task)
    assert result["status"] == expected
    assert "orders" not in result and "outcome" not in result


@pytest.mark.parametrize("attempts,reason", [(0, "NEVER_ATTEMPTED"), (1, "ATTEMPTED")])
def test_expired_state_does_not_imply_attempt_was_timely(attempts, reason):
    result = state(task={"attempts": attempts}, expiry_ms=999)
    assert result == {"status": "EXPIRED", "reason": reason, "attempts": attempts}


def test_terminal_order_and_candidate_priorities_are_distinct():
    assert state(candidate=True)["status"] == "CANDIDATE"
    assert (
        state(receipt={"outcome": "IGNORED", "reason": "ended"})["status"] == "RECEIPT"
    )
    result = state(
        orders=[{"status": "PREPARED", "filled_quantity": "0"}], expiry_ms=999
    )
    assert result["status"] == "ORDER" and result["orders"][0]["filled_quantity"] == "0"
    assert state(scoped=False, orders=result["orders"])["status"] == "UNKNOWN"
    assert state(expiry_ms=None)["status"] == "UNKNOWN"
    assert (
        state(task={"attempts": 1, "error_code": "password=not-for-ui"})["reason"]
        == "UNCLASSIFIED_DIAGNOSTIC"
    )


@pytest.mark.parametrize(
    "index,value",
    [
        (0, {}),
        (1, {}),
        (2, "other-instance"),
        (3, True),
        (3, 2),
        (5, "invalid"),
        (6, False),
    ],
)
def test_invalid_registered_metadata_never_falls_back_to_legacy(index, value):
    from dataclasses import asdict

    from v2_core.state import StateKey

    selected = binding()
    row = [
        asdict(
            StateKey(
                **asdict(selected.scope),
                namespace="strategy-deployment-v1",
                key=selected.instance_id,
            )
        ),
        asdict(selected.scope),
        selected.instance_id,
        1,
        1,
        "ACTIVE",
        True,
    ]
    row[index] = value

    class Connection:
        def execute(self, query, params):
            assert "WHERE state_id=%s" in query
            return self

        def fetchone(self):
            return row

    assert registered_producers(
        Connection(), selected.scope.account_id, "TYPED_STRATEGY", selected.instance_id
    ) == ((), "STRATEGY_DEPLOYMENT_INVALID")


def signal(conn, *, source="s3", environment="SANDBOX", age=0, expires=None):
    identity = str(uuid4())
    expiry = time.time_ns() // 1000000 + 60000 if expires is None else expires
    conn.execute(
        "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot,received_at) "
        "VALUES(%s,%s,%s,%s,%s::jsonb,statement_timestamp()-%s*interval '1 second')",
        (
            identity,
            source,
            environment,
            identity,
            json.dumps({"expires_at_ms": expiry}),
            age,
        ),
    )
    return {"id": identity, "expires_at_ms": str(expiry)}


def test_pg_registered_current_scope_not_newest_or_other_account(entry_database):
    selected = binding()
    publish(entry_database, selected)
    publish(
        entry_database,
        replace(selected, scope=replace(selected.scope, account_id="other")),
    )
    with entry_database() as conn:
        assert registered_producers(
            conn, selected.scope.account_id, "TYPED_STRATEGY", selected.instance_id
        ) == ((selected.instance_id,), "REGISTERED_DEPLOYMENT")
        assert (
            registered_producers(
                conn, selected.scope.account_id, "TYPED_STRATEGY", "absent"
            )[0]
            == ()
        )
        assert (
            registered_producers(
                conn, "unregistered", "TYPED_STRATEGY", selected.instance_id
            )[0]
            == ()
        )
        assert registered_producers(
            conn, selected.scope.account_id, "LEGACY", selected.instance_id
        )[0] == ("s6", "s8")
        for mode in ("OFF", "DRAINING", "SHADOW"):
            # Registration is visibility, never authority to open.
            scoped = replace(
                selected, scope=replace(selected.scope, account_id=mode), mode=mode
            )
            publish(entry_database, scoped)
            assert registered_producers(
                conn, mode, "TYPED_STRATEGY", selected.instance_id
            )[0] == (selected.instance_id,)


def test_pg_exact_typed_task_receipt_and_account_isolation(entry_database):
    account, producers = "current", ("causal-trend-v1",)
    consumer = consumers_for(account, producers)[0]
    other = consumers_for("other", producers)[0]
    legacy = consumers_for(account, ("s6",))[0]
    with entry_database() as conn:
        sample = signal(conn)
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts,error_code) VALUES(%s,%s,2,%s)",
            (consumer, sample["id"], "TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED"),
        )
        for excluded in (other, legacy):
            conn.execute(
                "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) VALUES(%s,%s,'IGNORED','wrong scope')",
                (excluded, sample["id"]),
            )
        observed = observe_signals(conn, [sample], account=account, producers=producers)
        assert observed[0]["observations"][0]["status"] == "EVALUATED_WAIT"
        conn.execute(
            "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) VALUES(%s,%s,'IGNORED','ended')",
            (consumer, sample["id"]),
        )
        observed = observe_signals(conn, [sample], account=account, producers=producers)
        assert observed[0]["observations"][0]["outcome"] == "IGNORED"
        assert (
            observe_signals(conn, [sample], account=account, producers=())[0][
                "observations"
            ][0]["status"]
            == "UNKNOWN"
        )


def test_pg_funnel_is_physical_recent_cohort_not_whole_day(entry_database):
    account, producers = "current", ("causal-trend-v1",)
    consumer = consumers_for(account, producers)[0]
    with entry_database() as conn:
        samples = [signal(conn, age=n) for n in range(7)]
        signal(conn, environment="LIVE")
        signal(conn, source="unrelated")
        signal(conn, age=172800)
        for sample in samples[:3]:
            conn.execute(
                "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts,error_code) VALUES(%s,%s,1,'TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED')",
                (consumer, sample["id"]),
            )
        result = bounded_funnel(conn, account=account, producers=producers, limit=3)
        assert result["signal_funnel_status"] == "BOUNDED_SAMPLE"
        (row,) = result["signal_funnel"]
        assert row["received"] == row["attempted"] == 3
        assert row["processed"] == row["intents"] == row["filled"] == 0
        assert row["truncated"] is True
        assert (
            bounded_funnel(conn, account="other", producers=producers, limit=3)[
                "signal_funnel"
            ][0]["attempted"]
            == 0
        )


def test_pg_registered_typed_trade_visible_without_legacy_or_other_scope(
    entry_database,
):
    selected = binding()
    publish(entry_database, selected)
    original = replace(intent(), producer=selected.instance_id)
    IntentStore(entry_database).admit(original)
    for changes in (
        {"producer": "s6"},
        {"environment": "LIVE"},
        {"account_id": "other"},
        {"producer": "other-strategy"},
    ):
        IntentStore(entry_database).admit(
            replace(intent(), **{"producer": selected.instance_id, **changes})
        )
    data = dashboard.DashboardData(
        entry_database,
        runtime_mode="TYPED_STRATEGY",
        typed_instance=selected.instance_id,
    )
    data.context = lambda _conn: {"account_id": selected.scope.account_id}
    result = data.overview(include_funnel=False)
    assert result["summary"]["trade_intents"] == 1
    assert [x["id"] for x in result["trades"]] == [original.intent_id]
    assert data.trade(original.intent_id)["producer"] == selected.instance_id
    with entry_database() as conn:
        assert (
            performance(conn, selected.scope.account_id)["summary"]["trade_intents"]
            == 1
        )
    data.typed_instance = "absent"
    result = data.overview(include_funnel=False)
    assert result["summary"]["trade_intents"] is None
    assert result["trades"] == [] and data.trade(original.intent_id) is None


def test_pg_optional_signal_timeout_does_not_blank_trade_results(
    entry_database, monkeypatch
):
    selected = binding()
    publish(entry_database, selected)
    with entry_database() as conn:
        signal(conn)

    def slow(conn, *_args, **_kwargs):
        conn.execute("SET LOCAL statement_timeout='1ms'")
        conn.execute("SELECT pg_sleep(0.05)")

    monkeypatch.setattr(dashboard, "observe_signals", slow)
    data = dashboard.DashboardData(
        entry_database,
        runtime_mode="TYPED_STRATEGY",
        typed_instance=selected.instance_id,
    )
    data.context = lambda _conn: {"account_id": selected.scope.account_id}
    result = data.overview(include_funnel=False)
    assert result["signals"][0]["observations"] == [
        {"status": "UNKNOWN", "reason": "OBSERVATION_TIMEOUT"}
    ]
    assert result["summary"]["trade_intents"] == 0


def test_pg_delivered_grants_allow_only_projection_reads(entry_database):
    from psycopg import sql
    from psycopg.errors import InsufficientPrivilege

    role = "qa_dash_typed_" + uuid4().hex
    selected = binding()
    publish(entry_database, selected)
    with entry_database() as conn:
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
        sample = signal(conn)
        conn.execute(
            sql.SQL(
                "CREATE ROLE {} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"
            ).format(sql.Identifier(role))
        )
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(role)
            )
        )
        # These are pre-existing read dependencies; new tables use delivered
        # restricted grants, never wholesale SELECT on business state.
        for table in (
            "v2_signal_receipts",
            "v2_inbound_signals",
            "v2_trade_intents",
            "v2_orders",
            "v2_fills",
        ):
            conn.execute(
                sql.SQL("GRANT SELECT ON {} TO {}").format(
                    sql.Identifier(table), sql.Identifier(role)
                )
            )
        grant = (
            (ROOT / "db/postgres_v2_dashboard_strategy_grants.sql")
            .read_text()
            .replace("trade_v2.", sql.Identifier(schema).as_string(conn) + ".")
            .replace(
                " TO tradev2dash;", " TO " + sql.Identifier(role).as_string(conn) + ";"
            )
        )
        conn.execute(grant)
        conn.execute(grant)

    @contextmanager
    def restricted():
        with entry_database() as conn:
            conn.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            yield conn

    try:
        with restricted() as conn:
            producers, status = registered_producers(
                conn, selected.scope.account_id, "TYPED_STRATEGY", selected.instance_id
            )
            assert status == "REGISTERED_DEPLOYMENT"
            assert (
                observe_signals(
                    conn,
                    [sample],
                    account=selected.scope.account_id,
                    producers=producers,
                )[0]["observations"][0]["status"]
                == "UNCLAIMED"
            )
            assert (
                bounded_funnel(
                    conn, account=selected.scope.account_id, producers=producers
                )["signal_funnel"][0]["received"]
                == 1
            )
        for query in (
            "SELECT * FROM v2_business_state",
            "SELECT * FROM v2_state_history",
            "SELECT lease_token FROM v2_strategy_tasks",
            "SELECT evidence_ref FROM v2_strategy_entry_candidates",
            "UPDATE v2_strategy_tasks SET attempts=attempts WHERE false",
            "DELETE FROM v2_strategy_entry_candidates WHERE false",
        ):
            with pytest.raises(InsufficientPrivilege), restricted() as conn:
                conn.execute(query)
    finally:
        with entry_database() as conn:
            conn.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
            conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


def test_browser_typed_wait_and_expiry_are_not_waiting_or_filled():
    result = subprocess.run(
        [
            "node",
            "-e",
            r"""
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const nodes={};const get=id=>nodes[id] ||= {addEventListener(){},classList:{remove(){}},setAttribute(){}};
const sandbox={document:{getElementById:get,querySelectorAll:()=>[],addEventListener(){}},window:{addEventListener(){}},fetch:()=>new Promise(()=>{}),setInterval(){},AbortController,setTimeout(){},clearTimeout(){}};
vm.createContext(sandbox);vm.runInContext(fs.readFileSync(process.argv[1],'utf8'),sandbox);
const run=x=>vm.runInContext(x,sandbox);
const text=run(`signalObservation({status:'EVALUATED_WAIT',reason:'TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED',attempts:2})`);
assert(text.includes('已评估'));assert(!text.includes('等待处理'));assert(!text.includes('成交'));
assert(run(`signalObservation({status:'EXPIRED',reason:'ATTEMPTED',attempts:1})`).includes('时点未核验'));
assert(run(`signalObservation({status:'ORDER',orders:[{status:'PREPARED',filled_quantity:'0'}]})`).includes('PREPARED'));
assert(!run(`signalObservation({status:'RETRY_ERROR',reason:'<script>'})`).includes('<script>'));
run(`renderFunnel({signal_funnel_status:'BOUNDED_SAMPLE',signal_funnel_limit_per_source:200,signal_funnel:[{source:'s3',received:200,attempted:150,processed:2,intents:1,filled:0,truncated:true}]})`);
assert(nodes['signal-funnel'].innerHTML.includes('不是全天总量'));
""",
            str(ROOT / "web/v2_dashboard/app.js"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
