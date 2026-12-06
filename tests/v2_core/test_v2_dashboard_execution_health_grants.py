"""Real disposable-PG observation and minimum dashboard grants; no live I/O."""

import json
import time
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg import sql
from psycopg.errors import InsufficientPrivilege
from test_v2_strategy_deployment import binding, publish

from services import v2_dashboard_execution_health as health
from services.v2_management_runtime import ManagementBinding
from tests.support.v2_admission import database as database_fixture
from v2_core.state import BusinessState, StateKey

database = database_fixture
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def health_database(database):
    selected = binding()
    route = ManagementBinding(
        selected.scope, str(uuid4()), str(uuid4()), 1, 1, str(uuid4())
    )
    with database() as conn:
        for name in (
            "20260925_tenant_registry.sql",
            "20260927_account_retirements.sql",
            "20260928_execution_routes.sql",
            "20260928_execution_draining.sql",
            "20260928_execution_controller.sql",
            "20261126_strategy_entry_candidates.sql",
        ):
            conn.execute((ROOT / "db/migrations" / name).read_text())
        conn.execute(
            (ROOT / "db/postgres_v2_dashboard_execution_health.sql").read_text()
        )
        conn.execute(
            "INSERT INTO v2_tenants(tenant_id,display_name) VALUES(%s,'QA')",
            (route.tenant_id,),
        )
        conn.execute(
            "INSERT INTO v2_tenant_accounts(registry_id,tenant_id,exchange,account_id,environment,product,display_name,credential_ref,version,status) VALUES(%s,%s,'BINANCE',%s,'SANDBOX','FUTURES','QA',%s,1,'ENROLLED_UNVERIFIED')",
            (route.registry_id, route.tenant_id, route.scope.account_id, str(uuid4())),
        )
        conn.execute(
            "INSERT INTO v2_execution_routes(tenant_id,environment,epoch,target_registry,binding_version,phase,worker_token) VALUES(%s,'SANDBOX',1,%s,1,'ACTIVE',%s)",
            (route.tenant_id, route.registry_id, route.worker_token),
        )
    publish(database, selected)
    context = {
        "registry_id": route.registry_id,
        "account_id": route.scope.account_id,
        "epoch": 1,
        "phase": "ACTIVE",
        "blockers": [],
        "alias": "QA",
    }
    return database, selected, route, context


def save_management(database, route, *, status="CLEAR", **changes):
    now = time.time_ns() // 1000000
    phases = {
        name: {
            "status": "CLEAR",
            "started_at_ms": now - 100,
            "finished_at_ms": now - 100,
        }
        for name in ("recovery", "protection", "exits")
    }
    payload = {
        "schema": "management-supervision-v1",
        "cycle_id": str(uuid4()),
        "account_scope": asdict(route.scope),
        "binding_digest": route.digest,
        "started_at_ms": now - 200,
        "finished_at_ms": now - 50,
        "status": status,
        "phases": phases,
        "execution_authorized": False,
        "entry_dispatch_enabled": False,
        **changes,
    }
    key = StateKey(
        **asdict(route.scope),
        namespace="testnet-trading-daemon-v1",
        key="management-latest",
    )
    store = BusinessState(database)
    old = store.read(key)
    store.change(
        key,
        expected_version=old.version if old else 0,
        request_key=str(uuid4()),
        payload=payload,
        reason="TESTNET_TRADING_DAEMON_CYCLE",
    )
    return key


def report(database, selected, route, context):
    with database() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute("SET LOCAL jit=off")
        return health.execution_health(
            conn,
            context=context,
            tenant_id=route.tenant_id,
            instance=selected.instance_id,
        )


def signal(database, *, source="s3", age=0):
    identity = str(uuid4())
    with database() as conn:
        conn.execute(
            "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot,received_at) VALUES(%s,%s,'SANDBOX',%s,%s::jsonb,clock_timestamp()-%s*interval '1 second')",
            (
                identity,
                source,
                identity,
                json.dumps(
                    {
                        "expires_at_ms": time.time_ns() // 1000000 + 60000,
                        "signal": "STRUCTURE_SCAN",
                    }
                ),
                age,
            ),
        )
    return identity


def test_pg_current_binding_digest_original_history_and_epoch(health_database):
    database, selected, route, context = health_database
    save_management(database, route)
    result = report(database, selected, route, context)
    assert result["checks"]["management"]["reason"] == "MANAGEMENT_COMPLETED"
    assert result["checks"]["strategy"]["generation"] == 1
    assert all(source["reason"] == "NO_RECENT_SIGNALS" for source in result["sources"])
    assert result["execution_authorized"] is False
    assert route.worker_token not in json.dumps(result)
    with database() as conn:
        conn.execute(
            "UPDATE v2_execution_routes SET epoch=2,worker_token=%s WHERE tenant_id=%s",
            (str(uuid4()), route.tenant_id),
        )
    result = report(database, selected, route, {**context, "epoch": 2})
    assert result["checks"]["management"]["reason"] == "MANAGEMENT_BINDING_MISMATCH"


def test_pg_current_history_tamper_cannot_borrow_original_clear(health_database):
    database, selected, route, context = health_database
    key = save_management(database, route)
    with database() as conn:
        conn.execute("ALTER TABLE v2_business_state DISABLE TRIGGER v2_state_version")
        conn.execute(
            "UPDATE v2_business_state SET payload=jsonb_set(payload,'{cycle_id}','\"tampered\"') WHERE state_id=%s",
            (key.identity,),
        )
        conn.execute("ALTER TABLE v2_business_state ENABLE TRIGGER v2_state_version")
    assert (
        report(database, selected, route, context)["checks"]["management"]["reason"]
        == "MANAGEMENT_HISTORY_MISMATCH"
    )


def test_pg_new_strategy_generation_excludes_previous_consumer_sample(health_database):
    database, selected, route, context = health_database
    save_management(database, route)
    identity = signal(database)
    with database() as conn:
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) VALUES(%s,%s,1)",
            (selected.consumer, identity),
        )
    assert (
        next(
            s
            for s in report(database, selected, route, context)["sources"]
            if s["source"] == "s3"
        )["counts"]["attempted"]
        == 1
    )
    newer = replace(selected, generation=2)
    publish(database, newer)
    result = report(database, newer, route, context)
    assert result["checks"]["strategy"]["generation"] == 2
    assert (
        next(s for s in result["sources"] if s["source"] == "s3")["reason"]
        == "NO_RECENT_SIGNALS"
    )


def test_pg_other_account_or_instance_never_supplies_task_facts(health_database):
    database, selected, route, context = health_database
    save_management(database, route)
    identity = signal(database)
    with database() as conn:
        for account, producer in (
            ("other", selected.instance_id),
            (selected.scope.account_id, "other-instance"),
        ):
            consumer = health.consumers_for(account, (producer,))[0]
            conn.execute(
                "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) VALUES(%s,%s,1)",
                (consumer, identity),
            )
    result = next(
        s
        for s in report(database, selected, route, context)["sources"]
        if s["source"] == "s3"
    )
    assert result["reason"] == "WAITING_ATTEMPT" and result["counts"]["attempted"] == 0


def test_pg_source_lookup_uses_recent_source_index_before_pk_probes(health_database):
    database, *_ = health_database
    signal(database)
    with database() as conn:
        conn.execute("SET LOCAL enable_seqscan=off")
        plan = conn.execute(
            "EXPLAIN (FORMAT JSON) SELECT signal_id,extract(epoch FROM received_at)*1000,snapshot->'expires_at_ms' FROM v2_inbound_signals WHERE environment='SANDBOX' AND source=%s AND received_at>=to_timestamp(%s::double precision/1000) ORDER BY received_at DESC LIMIT %s",
            ("s3", 0, 25),
        ).fetchone()[0]
    assert "v2_market_signal_demand" in json.dumps(plan)
    assert plan[0]["Plan"]["Node Type"] == "Limit"


@pytest.fixture
def restricted_dashboard(health_database):
    database, *_ = health_database
    role = "qa_execution_health_" + uuid4().hex
    with database() as conn:
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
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
        # Minimal existing dashboard reporting dependencies; the new file adds
        # only view SELECT and cannot grant route tokens, history or state.
        dependencies = {
            "v2_inbound_signals": "signal_id,source,environment,received_at,snapshot",
            "v2_signal_receipts": "consumer,signal_id,outcome,reason,intent_id",
            "v2_strategy_tasks": "consumer,signal_id,attempts,error_code,lease_until",
            "v2_strategy_entry_candidates": "consumer,signal_id",
            "v2_trade_intents": "intent_id,signal_id,account_id,producer,environment,exchange,product",
            "v2_orders": "order_id,episode_id,leg,status",
            "v2_fills": "order_id,quantity",
        }
        for table, columns in dependencies.items():
            conn.execute(
                sql.SQL("GRANT SELECT ({}) ON {} TO {}").format(
                    sql.SQL(columns), sql.Identifier(table), sql.Identifier(role)
                )
            )

    @contextmanager
    def restricted():
        with database() as conn:
            conn.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            yield conn

    def install():
        with database() as conn:
            statement = (
                ROOT / "db/postgres_v2_dashboard_execution_health_grants.sql"
            ).read_text()
            statement = statement.replace(
                "trade_v2.", sql.Identifier(schema).as_string(conn) + "."
            )
            statement = statement.replace(
                " TO tradev2dash;", " TO " + sql.Identifier(role).as_string(conn) + ";"
            )
            conn.execute(statement)

    try:
        yield restricted, install, health_database
    finally:
        with database() as conn:
            conn.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
            conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


def test_pg_minimal_grants_and_missing_view_grants_degrade(restricted_dashboard):
    restricted, install, (database, selected, route, context) = restricted_dashboard
    save_management(database, route)
    identity = signal(database)
    with database() as conn:
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts,error_code) VALUES(%s,%s,1,'CANDLE_ARCHIVE_STALE')",
            (selected.consumer, identity),
        )
    missing = report(restricted, selected, route, context)
    assert missing["status"] == "UNKNOWN"
    install()
    install()
    observed = report(restricted, selected, route, context)
    assert observed["checks"]["management"]["reason"] == "MANAGEMENT_COMPLETED"
    assert (
        next(s for s in observed["sources"] if s["source"] == "s3")["reason"]
        == "MARKET_WAIT"
    )
    assert route.worker_token not in json.dumps(observed)


@pytest.mark.parametrize("change", ["binding_version", "retirement"])
def test_pg_active_route_cannot_hide_stale_binding_or_retired_account(
    restricted_dashboard, change
):
    restricted, install, (database, selected, route, context) = restricted_dashboard
    install()
    save_management(database, route)
    assert (
        report(restricted, selected, route, context)["checks"]["route"]["status"]
        == "OBSERVED"
    )
    with database() as conn:
        if change == "binding_version":
            conn.execute(
                "UPDATE v2_tenant_accounts SET version=version+1 "
                "WHERE tenant_id=%s AND registry_id=%s",
                (route.tenant_id, route.registry_id),
            )
        else:
            conn.execute(
                "INSERT INTO v2_account_retirements(tenant_id,registry_id,reason) "
                "VALUES(%s,%s,'USER_REMOVED_INVALID_CREDENTIAL')",
                (route.tenant_id, route.registry_id),
            )
    result = report(restricted, selected, route, context)
    assert result["checks"]["route"]["phase"] == "ACTIVE"
    assert result["checks"]["route"]["status"] == "BLOCKED"
    assert result["checks"]["route"]["reason"] == "ROUTE_BINDING_MISMATCH"
    assert result["status"] == "BLOCKED"
    assert all(source["reason"] == "ROUTE_INACTIVE" for source in result["sources"])
    assert all(source["counts"] is None for source in result["sources"])
    assert route.worker_token not in json.dumps(result)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT worker_token FROM v2_execution_routes",
        "SELECT * FROM v2_business_state",
        "SELECT * FROM v2_state_history",
        "SELECT credential_ref FROM v2_tenant_accounts",
        "SELECT * FROM v2_account_retirements",
        "UPDATE v2_execution_routes SET epoch=epoch WHERE false",
        "DELETE FROM v2_strategy_tasks WHERE false",
        "INSERT INTO v2_strategy_tasks(consumer,signal_id) VALUES('denied','11111111-1111-4111-8111-111111111111')",
    ],
)
def test_pg_grants_never_expose_tokens_raw_state_credentials_or_writes(
    restricted_dashboard, query
):
    restricted, install, _ = restricted_dashboard
    install()
    with pytest.raises(InsufficientPrivilege), restricted() as conn:
        conn.execute(query)
