"""Job-local leases: pure failure boundaries and explicitly isolated PG checks."""

from types import SimpleNamespace

import pytest
from psycopg import sql
from psycopg.pq import TransactionStatus as Status
from psycopg.rows import tuple_row

from tests.support.v2_admission import database as database_fixture
from v2_core.job_connections import JobConnectionFactory
from v2_core.session_lock import session_advisory_lock

database = database_fixture


class FakeConnection:
    def __init__(self):
        self.closed = self.broken = self.autocommit = False
        self.row_factory = tuple_row
        self.prepare_threshold = None
        self.isolation_level = self.read_only = self.deferrable = None
        self.info = SimpleNamespace(transaction_status=Status.IDLE)
        self.statements, self.failures = [], {}
        self.commits = self.rollbacks = 0

    def execute(self, statement, *_params, **kwargs):
        text = statement if isinstance(statement, str) else repr(statement)
        self.statements.append((text, kwargs))
        if text in self.failures:
            raise self.failures[text]
        if not self.autocommit:
            self.info.transaction_status = Status.INTRANS
        return SimpleNamespace(fetchone=lambda: (True,))

    def commit(self):
        self.commits += 1
        if "commit" in self.failures:
            raise self.failures["commit"]
        self.info.transaction_status = Status.IDLE

    def rollback(self):
        self.rollbacks += 1
        if "rollback" in self.failures:
            raise self.failures["rollback"]
        self.info.transaction_status = Status.IDLE

    def close(self):
        self.closed = True
        if "close" in self.failures:
            raise self.failures["close"]


@pytest.fixture
def pure(monkeypatch):
    import v2_core.job_connections as module

    connections, arguments = [], []

    def connect(*args, **kwargs):
        arguments.append((args, kwargs))
        conn = FakeConnection()
        connections.append(conn)
        return conn

    monkeypatch.setattr(module._JobConnection, "connect", connect)
    return connections, arguments


def factory(**kwargs):
    return JobConnectionFactory("qa-dsn", schema="qa_schema", **kwargs)


def test_pure_each_reused_lease_reestablishes_original_transaction_contract(pure):
    connections, arguments = pure
    with factory() as connect:
        with connect() as first:
            first.execute("SELECT first")
        with connect() as second:
            second.execute("SELECT second")
        assert first is second
        assert first.commits == 2
        text = [s for s, _ in first.statements]
        expected = [
            "SET TRANSACTION READ WRITE",
            repr(
                sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                    sql.Identifier("qa_schema")
                )
            ),
            "SET LOCAL synchronous_commit TO on",
            "SET LOCAL TIME ZONE 'Asia/Shanghai'",
            "SET LOCAL lock_timeout TO '5s'",
            "SET LOCAL statement_timeout TO '30s'",
        ]
        assert text[:6] == text[8:14] == expected
        assert [kw for s, kw in first.statements if s == "DISCARD ALL"] == [
            {"prepare": False},
            {"prepare": False},
        ]
        assert arguments[0][1] == {
            "connect_timeout": 5,
            "application_name": "trade_engine_v2",
            "prepare_threshold": None,
        }
    assert len(connections) == 1 and first.closed


def test_pure_nested_owner_commit_rollback_and_capacity_are_independent(pure):
    with factory(max_connections=2) as connect:
        with session_advisory_lock(connect, "qa-lock") as acquired:
            assert acquired
            with connect() as business:
                assert business is not pure[0][0]
                with (
                    pytest.raises(RuntimeError, match="JOB_CONNECTION_CAPACITY"),
                    connect(),
                ):
                    pytest.fail("must not acquire a third connection")
        assert len(pure[0]) == 2
        assert pure[0][0].commits == 3  # explicit lock/unlock + lease exit
        assert pure[0][0].rollbacks == 1


@pytest.mark.parametrize("stage", ["setup", "body", "commit", "reset"])
def test_pure_any_exception_discards_without_retry_and_preserves_original(pure, stage):
    original = RuntimeError("original-private-detail")
    with factory() as connect:
        if stage == "setup":
            conn = connect._take()
            conn.failures["SET TRANSACTION READ WRITE"] = original
            connect._idle.append(conn)
        with pytest.raises(RuntimeError) as caught, connect() as conn:
            conn.failures["close"] = RuntimeError("cleanup-detail")
            if stage == "body":
                conn.failures["rollback"] = RuntimeError("rollback-detail")
                raise original
            if stage == "commit":
                conn.failures["commit"] = original
            if stage == "reset":
                conn.failures["DISCARD ALL"] = original
        assert caught.value is original
        assert len(pure[0]) == 1 and pure[0][0].closed
        with connect() as replacement:
            assert replacement is not pure[0][0]
        assert len(pure[0]) == 2


@pytest.mark.parametrize("state", [Status.ACTIVE, Status.INTRANS, Status.UNKNOWN])
def test_pure_non_idle_after_commit_is_never_reused(pure, state):
    with factory() as connect:
        with (
            pytest.raises(RuntimeError, match="JOB_CONNECTION_NOT_IDLE"),
            connect() as conn,
        ):
            conn.commit = lambda: setattr(conn.info, "transaction_status", state)
        assert pure[0][0].closed


def test_pure_caught_aborted_transaction_and_closed_connections_are_discarded(pure):
    with factory() as connect:
        with connect() as aborted:
            aborted.info.transaction_status = Status.INERROR
        assert aborted.closed and aborted.commits == 0 and aborted.rollbacks == 1
        with connect() as closed:
            closed.close()
        assert len(pure[0]) == 2


def test_pure_stale_idle_socket_fails_without_automatic_reconnect(pure):
    with factory() as connect:
        with connect() as first:
            pass
        first.broken = True
        with pytest.raises(RuntimeError, match="JOB_CONNECTION_NOT_IDLE"), connect():
            pytest.fail("must not borrow a broken socket")
        assert first.closed and len(pure[0]) == 1


def test_pure_close_closes_idle_and_leased_and_is_idempotent(pure):
    connect = factory()
    with connect() as leased:
        with connect() as idle:
            pass
        connect.close()
        assert leased.closed and idle.closed
    connect.close()
    with pytest.raises(RuntimeError, match="JOB_CONNECTION_FACTORY_CLOSED"), connect():
        pytest.fail("closed factory cannot restart")


def test_pure_fork_and_invalid_configuration_fail_before_connect(pure, monkeypatch):
    for value in (0, 9, True, "4"):
        with pytest.raises(ValueError, match="JOB_CONNECTION_LIMIT_REQUIRED"):
            factory(max_connections=value)
    with pytest.raises(ValueError):
        JobConnectionFactory("qa", schema="public")
    connect = factory()
    monkeypatch.setattr("v2_core.job_connections.os.getpid", lambda: connect._pid + 1)
    with pytest.raises(RuntimeError, match="JOB_CONNECTION_PROCESS_CHANGED"), connect():
        pytest.fail("forked child cannot borrow parent socket")
    assert not pure[0]


def test_pure_read_only_and_changed_python_settings_do_not_leak(pure):
    with factory(read_only=True) as connect:
        with connect() as first:
            first.prepare_threshold = 5
        assert first.closed
        with connect() as second:
            assert second.prepare_threshold is None
            assert second.statements[0][0] == "SET TRANSACTION READ ONLY"


def test_pure_preparing_cannot_be_temporarily_enabled():
    from v2_core.job_connections import _JobConnection

    conn = SimpleNamespace(_prepared=SimpleNamespace(prepare_threshold=5))
    _JobConnection.prepare_threshold.fset(conn, None)
    assert conn._prepared.prepare_threshold is None
    for value in (0, 5, True):
        with pytest.raises(ValueError, match="JOB_CONNECTION_PREPARING_DISABLED"):
            _JobConnection.prepare_threshold.fset(conn, value)
    assert conn._prepared.prepare_threshold is None


def pg_factory(database, **kwargs):
    # This fixture already proves the QA socket/cluster identity before we
    # inspect its DSN. No production service factory is ever imported here.
    with database() as conn:
        dsn = conn.info.dsn
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
    return JobConnectionFactory(dsn, schema=schema, **kwargs)


def test_pg_reuses_socket_but_not_transaction_session_state_or_prepared_cache(database):
    with pg_factory(database) as connect:
        with connect() as first:
            pid, xid, user = first.execute(
                "SELECT pg_backend_pid(),txid_current(),current_user"
            ).fetchone()
            first.execute("CREATE TEMP TABLE qa_temp_pool(value int)")
            first.execute("SET application_name='must-not-leak'")
            first.execute("SET TIME ZONE 'UTC'")
            first.execute("SET ROLE pg_read_all_data")
            assert first.execute("SELECT %s::int", (7,), prepare=True).fetchone() == (
                7,
            )
        with connect() as second:
            assert second is first and second.info.backend_pid == pid
            assert second.execute("SELECT txid_current()").fetchone()[0] != xid
            assert second.execute("SELECT current_user").fetchone() == (user,)
            assert second.execute("SHOW application_name").fetchone() == (
                "trade_engine_v2",
            )
            assert second.execute("SHOW TimeZone").fetchone() == ("Asia/Shanghai",)
            assert second.execute("SHOW synchronous_commit").fetchone() == ("on",)
            assert second.execute("SHOW lock_timeout").fetchone() == ("5s",)
            assert second.execute("SHOW statement_timeout").fetchone() == ("30s",)
            assert second.execute(
                "SELECT to_regclass('pg_temp.qa_temp_pool')"
            ).fetchone() == (None,)
            # Explicit prepare=True must not create a client prepared cache
            # on either supported psycopg version.
            assert second.execute("SELECT %s::int", (8,), prepare=True).fetchone() == (
                8,
            )
            assert second.execute(
                "SELECT count(*) FROM pg_prepared_statements"
            ).fetchone() == (0,)


def test_pg_nested_session_lock_and_discard_release_session_locks(database):
    with pg_factory(database, max_connections=2) as connect:
        with session_advisory_lock(connect, "qa-pooled-lock") as held:
            assert held
            with session_advisory_lock(connect, "qa-pooled-lock") as competing:
                assert competing is False
        with connect() as conn:
            assert conn.execute("SELECT pg_try_advisory_lock(71213003)").fetchone() == (
                True,
            )
            conn.commit()  # Session lock survives explicit owner transaction.
        with database() as external:
            assert external.execute(
                "SELECT pg_try_advisory_lock(71213003)"
            ).fetchone() == (True,)
            assert external.execute(
                "SELECT pg_advisory_unlock(71213003)"
            ).fetchone() == (True,)


def test_pg_body_rollback_new_connection_and_read_only_contract(database):
    with database() as conn:
        conn.execute("CREATE TABLE qa_pool_work(value int)")
    with pg_factory(database) as connect:
        with pytest.raises(ValueError, match="rollback"), connect() as first:
            first.execute("INSERT INTO qa_pool_work VALUES(1)")
            raise ValueError("rollback")
        assert first.closed
        with connect() as second:
            assert second is not first
            assert second.execute("SELECT count(*) FROM qa_pool_work").fetchone() == (
                0,
            )
            second.execute("INSERT INTO qa_pool_work VALUES(2)")
    with pg_factory(database, read_only=True) as connect, connect() as reader:
        assert reader.execute("SHOW transaction_read_only").fetchone() == ("on",)
        assert reader.execute("SELECT value FROM qa_pool_work").fetchone() == (2,)
