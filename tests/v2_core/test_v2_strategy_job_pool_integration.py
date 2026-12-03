"""Real typed jobs on bounded PG leases; synthetic market facts, no venue I/O."""

from threading import Event
from types import SimpleNamespace

import pytest
from psycopg.pq import TransactionStatus

from services.v2_strategy_candidate_producer import CandidateProducer
from services.v2_strategy_entry_job import run_entry_work
from tests.support.v2_admission import database as database_fixture
from tests.v2_core import test_v2_strategy_deployment_execution as financial
from tests.v2_core.test_v2_settlement_execution_fence import (
    fenced as fenced_fixture,
)
from tests.v2_core.test_v2_settlement_execution_fence import route_update
from tests.v2_core.test_v2_strategy_candidate_producer import scene
from tests.v2_core.test_v2_strategy_entry_job import case
from tests.v2_core.test_v2_strategy_plan_admission import counts
from v2_core.job_connections import JobConnectionFactory
from v2_core.session_lock import session_advisory_lock

database = database_fixture
fenced = fenced_fixture


class ObservedJobConnections(JobConnectionFactory):
    """Observe leases without replacing transactions, SQL, or backend sessions."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.peak_leases = 0
        self.backends = set()
        self.connections = set()

    @property
    def leased(self):
        return self._all.difference(self._idle)

    def _take(self):
        conn = super()._take()
        self.backends.add(conn.info.backend_pid)
        self.connections.add(conn)
        self.peak_leases = max(self.peak_leases, len(self.leased))
        return conn


def pool_for(fenced):
    # The shared fixture already enforces the dedicated QA Unix socket/cluster.
    # Do not inspect any deployment DSN or credential file.
    with fenced.admin() as conn:
        dsn = conn.info.dsn
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
    return ObservedJobConnections(dsn, schema=schema, max_connections=4)


def run(connect, selected, **changes):
    return run_entry_work(
        connect,
        **{
            "binding": selected.binding,
            "registry": selected.registry,
            "producer": selected.deployment.instance_id,
            "source": "tv_bridge",
            "stop": selected.stop,
            "clock_ms": financial.now,
            **changes,
        },
    )


def assert_pool_released(pool):
    assert not pool.leased
    assert 2 <= pool.peak_leases <= 4
    assert len(pool.backends) <= 4
    assert all(
        conn.info.transaction_status == TransactionStatus.IDLE
        for conn in pool.connections
        if not conn.closed
    )


@pytest.mark.parametrize(
    "action,expected", [("OPEN", "PREPARED"), ("IGNORED", "IGNORED")]
)
def test_pg_real_batch_and_durable_replay_fit_four_connection_job_pool(
    fenced, action, expected
):
    selected = case(fenced, action=action)
    with pool_for(fenced) as pool:
        result = run(pool, selected)
        assert result["status"] == "COMPLETED", result
        assert result["signals"] == {selected.identity: expected}
        assert result["history_error"] is None
        assert result["execution_authorized"] is False
        assert_pool_released(pool)
        before = counts(fenced.admin)
        assert run(pool, selected)["signals"] == {}
        assert counts(fenced.admin) == before
        assert_pool_released(pool)
    assert all(conn.closed for conn in pool.connections)
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT count(*) FROM v2_orders WHERE status<>'PREPARED'"
        ).fetchone() == (0,)


def test_pg_nested_busy_batch_cannot_reset_committed_outer_session_lock(fenced):
    selected = case(fenced, action="IGNORED")
    key = "typed-entry-batch:" + selected.worker.scope.consumer
    with pool_for(fenced) as pool:
        with session_advisory_lock(pool, key) as acquired:
            assert acquired is True
            (owner,) = pool.leased
            # Owner committed before the nested job. Its idle transaction does
            # not mean its lease or session advisory lock can be recycled.
            assert owner.info.transaction_status == TransactionStatus.IDLE
            result = run(pool, selected)
            assert result["status"] == "BUSY", result
            assert pool.leased == {owner}
            with fenced.admin() as other:
                assert other.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s,0))", (key,)
                ).fetchone() == (False,)
        assert_pool_released(pool)
        assert run(pool, selected)["signals"] == {selected.identity: "IGNORED"}
        assert_pool_released(pool)
    with session_advisory_lock(fenced.admin, key) as acquired:
        assert acquired is True


def test_pg_unfrozen_producer_to_store_admission_and_prepare_uses_pool(fenced):
    selected = scene(fenced)
    original = selected.producer
    ports_seen = []
    with pool_for(fenced) as pool:

        def checked(port, callback):
            def call(*args, **kwargs):
                # Only the dedicated, explicitly committed session-lock owner
                # may span market/account/safety I/O. No business transaction.
                assert len(pool.leased) == 1
                assert all(
                    conn.info.transaction_status == TransactionStatus.IDLE
                    for conn in pool.leased
                )
                ports_seen.append(port)
                return callback(*args, **kwargs)

            return call

        producer = CandidateProducer(
            pool,
            binding=selected.binding,
            registry=financial.REGISTRY,
            instance_id=selected.deployment.instance_id,
            source="tv_bridge",
            market_reader=SimpleNamespace(
                read_latest=checked("market", original.market.read_latest)
            ),
            account_reader=checked("account", original.account),
            execution_reader=checked("execution", original.execution),
            stop=Event(),
        )
        selected.registry, selected.stop = financial.REGISTRY, producer.stop
        assert producer._state(selected.identity).candidate is None
        result = run(pool, selected, candidate_producer=producer)
        assert result["status"] == "COMPLETED", result
        assert result["signals"] == {selected.identity: "PREPARED"}, result
        assert ports_seen == ["market", "account", "execution"]
        saved = producer._state(selected.identity)
        assert saved.candidate is None
        assert saved.receipt.outcome == "INTENT"
        assert_pool_released(pool)
        before = counts(fenced.admin)
        assert run(pool, selected, candidate_producer=producer)["signals"] == {}
        assert counts(fenced.admin) == before
        assert ports_seen == ["market", "account", "execution"]
        assert_pool_released(pool)
    assert all(conn.closed for conn in pool.connections)


def test_pg_reused_sessions_do_not_cache_open_route_permission(fenced):
    selected = case(fenced, action="IGNORED")
    with pool_for(fenced) as pool:
        with pool():
            pass
        route_update(fenced, "SET phase='DRAINING'")
        before = counts(fenced.admin)
        with pytest.raises(ValueError, match="EXECUTION_FENCED"):
            run(pool, selected)
        assert counts(fenced.admin) == before
        assert not pool.leased
        route_update(fenced, "SET phase='ACTIVE'")
        assert run(pool, selected)["signals"] == {selected.identity: "IGNORED"}
    assert all(conn.closed for conn in pool.connections)
