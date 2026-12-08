"""Isolated-QA-only typed health persistence and current-history checks."""

import json
import threading
import time
from dataclasses import asdict, replace
from types import SimpleNamespace
from uuid import uuid4

from psycopg.types.json import Jsonb
from test_v2_account_inventory import TelegramConnection
from test_v2_native_stop_notification import notice
from test_v2_trading_health import opening
from test_v2_typed_health import sample

from services import v2_managed_health as managed
from services import v2_managed_testnet as ports_module
from services.v2_management_runtime import REASON
from services.v2_trading_health import TradingHealth
from services.v2_typed_health import ManagementHeartbeat
from tests.support.v2_admission import database as database_fixture
from v2_core.state import BusinessState, StateKey
from v2_core.telegram import TelegramOperationalSink

database = database_fixture


def test_typed_heartbeat_requires_current_committed_management_identity(database):
    value = sample()
    clock = time.time_ns() // 1000000
    for name in ("started_at_ms", "finished_at_ms"):
        value.payload[name] += clock - 2000
    for phase in value.payload["phases"].values():
        for name in ("started_at_ms", "finished_at_ms"):
            phase[name] += clock - 2000
    store = BusinessState(database)
    store.change(
        StateKey(
            **asdict(value.scope), namespace="testnet-trading-daemon-v1", key="latest"
        ),
        expected_version=0,
        request_key="legacy",
        reason=REASON,
        payload={"status": "RUNNING", "account_scope": asdict(value.scope)},
    )
    probe = ManagementHeartbeat(
        database,
        tenant=value.binding.tenant_id,
        scope=value.scope,
        route_for=lambda: value.route,
        max_age_seconds=30,
    )
    assert probe() == "DAEMON_HEARTBEAT_MISSING"
    result = store.change(
        value.key,
        expected_version=0,
        request_key="typed",
        reason=REASON,
        payload=value.payload,
    )
    assert result.code == "APPLIED" and probe() is None
    assert probe.completion_status == "CURRENT"
    value.route["epoch"] += 1
    assert probe() == "DAEMON_HEARTBEAT_INVALID"
    value.route["epoch"] -= 1
    # A new current checkpoint cannot borrow an older valid history row.
    store.change(
        value.key,
        expected_version=1,
        request_key="wrong-origin",
        reason="UNVERIFIED_ORIGIN",
        payload=value.payload,
    )
    assert probe() == "DAEMON_HEARTBEAT_INVALID"


def test_typed_health_keeps_real_rejections_without_legacy_pipeline_or_jev(database):
    health = TradingHealth(
        database,
        account_id="test-account",
        runtime_mode="TYPED_STRATEGY",
        tv_enabled=True,
        quant_enabled=True,
    )
    store = BusinessState(database)
    old = StateKey(**asdict(health.scope), namespace="trading-health-v1", key="latest")
    store.change(
        old,
        expected_version=0,
        request_key="legacy-health",
        reason="QA",
        payload={
            "account_scope": asdict(health.scope),
            "active": ["SIGNAL_CONSUMPTION_LAG", "JEV_MODEL_DEGRADED"],
            "findings": {"SIGNAL_CONSUMPTION_LAG": {"s6:s3": {"count": 9}}},
            "first_seen_ms": {"SIGNAL_CONSUMPTION_LAG": 0},
        },
    )
    store.change(
        StateKey(
            **asdict(health.scope),
            namespace="trading-pipeline-cycle-v1",
            key=str(uuid4()),
        ),
        expected_version=0,
        request_key="legacy-pipeline",
        reason="QA",
        payload={
            "status": "ENTRY_BLOCKED",
            "started_at_ms": 1,
            "finished_at_ms": 2,
            "phases": {"protection": {"status": "BLOCKED"}},
        },
    )
    for _ in range(3):
        opening(database)
    assert health() == {"OPENING_SUBMISSION_STALLED"}
    saved = json.loads(store.read(health.key).payload_json)
    assert saved["execution_health"] == "UNKNOWN"
    assert saved["execution_authorized"] is False
    assert saved["typed_queue_observation"] == "NOT_EVALUATED"
    assert saved["opening"]["rejected"] == 3
    assert saved["queue_diagnostics"] == {} and saved["jev_budget"] is None
    assert (
        "SIGNAL_CONSUMPTION_LAG" in json.loads(store.read(old).payload_json)["active"]
    )


def test_actual_typed_health_delivers_only_native_alerts_with_retry_and_dedup(
    database, monkeypatch
):
    """Exercise the production factory, real projector, durable queue and DM sink."""
    value = sample()
    connection = TelegramConnection()
    connection.status = 500
    connection.raw = b'{"ok":true,"result":{"message_id":1,"chat":{"id":123}}}'
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", "/not-read-in-test")
    monkeypatch.setattr(
        managed,
        "_notification_credentials",
        lambda _: {
            "TG_NOTIFY_TOKEN": "12345:abcdefghijklmnop",
            "TG_NOTIFY_CHAT_ID": "-123",
        },
    )
    monkeypatch.setattr(ports_module, "database", lambda: database)
    monkeypatch.setattr(ports_module, "scope_for", lambda *_: value.scope)
    monkeypatch.setattr(
        managed,
        "TradingHealth",
        lambda *_args, **_kwargs: SimpleNamespace(notification_details=lambda _: None),
    )
    monkeypatch.setattr(
        managed, "DependencyAssessment", lambda **_: lambda: frozenset()
    )

    def transport(host, timeout):
        assert host == "api.telegram.org" and timeout == 10
        return connection

    monkeypatch.setattr(
        managed,
        "TelegramOperationalSink",
        lambda **kwargs: TelegramOperationalSink(
            **kwargs, connection_factory=transport
        ),
    )

    def monitor():
        return managed.build_managed_health(
            value.binding.tenant_id,
            {
                "V2_CONTROLLER_WORKER_MODE": "TYPED_STRATEGY",
                "V2_TG_ALERT_CHAT_ID": "123",
            },
            threading.Event(),
            runtime_snapshot=lambda: value.report,
        )

    excluded, selected = [], []
    with database() as conn:
        rows = [
            (value.scope, "PROTECTION_RECOVERY", "BLOCKED"),
            (
                replace(value.scope, account_id="other"),
                "PROTECTION_RECOVERY",
                "NATIVE_STOP_STALLED",
            ),
            (
                replace(value.scope, environment="LIVE"),
                "PROTECTION_RECOVERY",
                "NATIVE_STOP_STALLED",
            ),
            (value.scope, "ACCOUNT_INVENTORY", "NATIVE_STOP_STALLED"),
            (value.scope, "PROTECTION_RECOVERY", "NATIVE_STOP_STALLED"),
            (value.scope, "PROTECTION_RECOVERY", "NATIVE_STOP_STALLED"),
        ]
        for index, (scope, kind, status) in enumerate(rows):
            identity = str(uuid4())
            (selected if index >= 4 else excluded).append(identity)
            conn.execute(
                """INSERT INTO v2_operational_outbox
                (event_id,scope_id,dedup_key,event_type,payload,created_at)
                VALUES (%s,%s,%s,%s,%s,clock_timestamp()-%s*interval '1 second')""",
                (
                    identity,
                    scope.environment,
                    identity,
                    kind,
                    Jsonb(
                        notice(
                            account_id=scope.account_id,
                            account_scope=asdict(scope),
                            status=status,
                        )
                    ),
                    100 - index,
                ),
            )
    observer = monitor()
    assert observer.step(value.route)["status"] == "MONITORED"
    assert len(connection.calls) == 1  # Bounded one-event delivery, despite backlog.
    with database() as conn:
        assert conn.execute(
            "SELECT event_id::text,attempts,error_code FROM v2_operational_attempts"
        ).fetchall() == [(selected[0], 1, "TelegramDeliveryError")]
        assert conn.execute(
            "SELECT count(*) FROM v2_operational_receipts"
        ).fetchone() == (0,)
        # Keep the failed event deferred deterministically; do not sleep in QA.
        conn.execute(
            "UPDATE v2_operational_attempts SET next_attempt_at=clock_timestamp()+interval '1 hour'"
        )
    connection.status = 200
    assert observer.step(value.route)["status"] == "MONITORED"
    assert len(connection.calls) == 2  # Failed notice cannot starve the next one.
    with database() as conn:
        assert conn.execute(
            "SELECT event_id::text FROM v2_operational_receipts"
        ).fetchall() == [(selected[1],)]
        conn.execute(
            "UPDATE v2_operational_attempts SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE event_id=%s",
            (selected[0],),
        )
    restarted = monitor()
    assert restarted.step(value.route)["status"] == "MONITORED"
    assert restarted.step(value.route)["status"] == "MONITORED"
    assert len(connection.calls) == 3  # Successful receipts survive reconstruction.
    with database() as conn:
        assert dict(
            conn.execute(
                "SELECT event_id::text,attempts FROM v2_operational_attempts"
            ).fetchall()
        ) == {selected[0]: 2, selected[1]: 1}
        assert {
            row[0]
            for row in conn.execute(
                "SELECT event_id::text FROM v2_operational_receipts"
            ).fetchall()
        } == set(selected)
        assert conn.execute(
            "SELECT count(*) FROM v2_operational_outbox WHERE event_id=ANY(%s::uuid[])",
            (excluded,),
        ).fetchone() == (len(excluded),)
    assert all(
        json.loads(call[1]["body"])["chat_id"] == "123" for call in connection.calls
    )
