"""Small process-local connection leases, scoped to one bounded synchronous job.

Every lease is a fresh transaction, not a cached view or execution permission.
The caller must close this factory at job exit. Nested leases never share their
connection; no background thread, blocking wait, reconnection or retry exists.
"""

import os
from contextlib import contextmanager
from threading import RLock

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from v2_core.database import connection_factory


class _JobConnection(psycopg.Connection):
    @psycopg.Connection.prepare_threshold.setter
    def prepare_threshold(self, value):
        # psycopg 3.1 does not invalidate its client prepared cache on DISCARD
        # ALL, unlike 3.3. Fixed None also disables execute(prepare=True) on
        # both versions; prohibit temporary enable/disable around lease return.
        if value is not None:
            raise ValueError("JOB_CONNECTION_PREPARING_DISABLED")
        psycopg.Connection.prepare_threshold.fset(self, None)


class JobConnectionFactory:
    """Lease at most eight sockets; never share across jobs or fork boundaries.

    Session state is discarded only after an acknowledged successful commit.
    An errored/closed/unclean connection is discarded, never repaired for reuse.
    Callers may commit/rollback explicitly (e.g. a dedicated session-lock owner).
    Python adapter/handler customization is unsupported by this internal helper;
    consumers must use the same ordinary psycopg API as connection_factory.
    """

    def __init__(self, dsn, *, schema, read_only=False, max_connections=4):
        # Reuse exactly the original configuration validation, without I/O.
        connection_factory(dsn, schema=schema, read_only=read_only)
        if type(max_connections) is not int or not 1 <= max_connections <= 8:
            raise ValueError("JOB_CONNECTION_LIMIT_REQUIRED")
        self._dsn, self._schema, self._read_only = dsn, schema, read_only
        self._maximum, self._pid = max_connections, os.getpid()
        self._lock = RLock()
        self._all, self._idle = set(), []
        self._closed = False

    def _require_owner(self):
        if os.getpid() != self._pid:
            raise RuntimeError("JOB_CONNECTION_PROCESS_CHANGED")
        if self._closed:
            raise RuntimeError("JOB_CONNECTION_FACTORY_CLOSED")

    @staticmethod
    def _idle_connection(conn):
        return (
            not conn.closed
            and not conn.broken
            and conn.info.transaction_status == TransactionStatus.IDLE
        )

    def _take(self):
        with self._lock:
            self._require_owner()
            if self._idle:
                conn = self._idle.pop()
                if not self._idle_connection(conn):
                    self._discard(conn)
                    # Do not silently reconnect after an invalid pooled socket.
                    raise RuntimeError("JOB_CONNECTION_NOT_IDLE")
                return conn
            if len(self._all) >= self._maximum:
                raise RuntimeError("JOB_CONNECTION_CAPACITY")
            conn = _JobConnection.connect(
                self._dsn,
                connect_timeout=5,
                application_name="trade_engine_v2",
                prepare_threshold=None,
            )
            self._all.add(conn)
            return conn

    def _discard(self, conn, *, suppress=False):
        with self._lock:
            self._all.discard(conn)
            if conn in self._idle:
                self._idle.remove(conn)
        try:
            conn.close()
        except BaseException:
            # Cleanup must never replace a body/commit/rollback/reset exception.
            if not suppress:
                raise

    def _configure(self, conn):
        conn.execute(
            "SET TRANSACTION READ ONLY"
            if self._read_only
            else "SET TRANSACTION READ WRITE"
        )
        conn.execute(
            sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(
                sql.Identifier(self._schema)
            )
        )
        conn.execute("SET LOCAL synchronous_commit TO on")
        conn.execute("SET LOCAL TIME ZONE 'Asia/Shanghai'")
        conn.execute("SET LOCAL lock_timeout TO '5s'")
        conn.execute("SET LOCAL statement_timeout TO '30s'")

    def _return(self, conn):
        if conn.closed:
            self._discard(conn)
            return
        if conn.info.transaction_status == TransactionStatus.INERROR:
            # Like Connection.__exit__, an already aborted transaction cannot
            # commit business work. Unlike a fresh factory, never retain it.
            conn.rollback()
            self._discard(conn)
            return
        conn.commit()
        if not self._idle_connection(conn):
            raise RuntimeError("JOB_CONNECTION_NOT_IDLE")
        if (
            conn.autocommit
            or conn.row_factory is not tuple_row
            or conn.prepare_threshold is not None
            or conn.isolation_level is not None
            or conn.read_only is not None
            or conn.deferrable is not None
        ):
            self._discard(conn)
            return
        # DISCARD ALL resets role, GUCs, session advisory locks, temp objects,
        # LISTEN and server prepared state. Client automatic preparation is
        # permanently disabled, so DISCARD cannot leave a stale client cache
        # on older psycopg versions. No private driver API is needed.
        conn.autocommit = True
        conn.execute("DISCARD ALL", prepare=False)
        if not self._idle_connection(conn):
            raise RuntimeError("JOB_CONNECTION_NOT_IDLE")
        conn.autocommit = False
        with self._lock:
            if self._closed or os.getpid() != self._pid:
                self._discard(conn)
            else:
                self._idle.append(conn)

    @contextmanager
    def __call__(self):
        conn = self._take()
        try:
            self._configure(conn)
            yield conn
        except BaseException:
            try:
                if not conn.closed:
                    conn.rollback()
            except BaseException:  # noqa: BLE001, S110 - preserve original failure without sensitive driver logging
                pass
            self._discard(conn, suppress=True)
            raise
        else:
            try:
                self._return(conn)
            except BaseException:
                self._discard(conn, suppress=True)
                raise

    def close(self):
        # Never touch a parent's libpq sockets from a forked child.
        if os.getpid() != self._pid:
            raise RuntimeError("JOB_CONNECTION_PROCESS_CHANGED")
        with self._lock:
            self._closed = True
            connections = tuple(self._all)
        first_error = None
        for conn in connections:
            try:
                self._discard(conn)
            except BaseException as exc:  # noqa: BLE001 - close every socket before surfacing first error
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def __enter__(self):
        with self._lock:
            self._require_owner()
        return self

    def __exit__(self, exc_type, *_):
        try:
            self.close()
        except BaseException:
            if exc_type is None:
                raise
