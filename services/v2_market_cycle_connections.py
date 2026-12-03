"""Opt-in PG socket reuse within one synchronous market collection cycle.

Every lease retains JobConnectionFactory's transaction/reset contract. The
daemon's lifetime advisory-lock connection must use the original factory.
Workers join inside run_once before ordinary cycle exit; failed worker shutdown
is fatal and fences this adapter while all remaining sockets are closed.
"""

import os
from contextlib import contextmanager
from threading import RLock, get_ident


class MarketCycleShutdownFailed(BaseException):
    """Unconfirmed socket cleanup requires process exit, never another cycle."""


class MarketCycleConnections:
    def __init__(self, connect, *, enabled=False):
        if not callable(connect) or type(enabled) is not bool:
            raise ValueError("MARKET_CYCLE_CONNECTION_PORT_REQUIRED")
        job_context = getattr(connect, "job_context", None)
        if enabled and not callable(job_context):
            raise ValueError("MARKET_CYCLE_CONNECTION_FACTORY_REQUIRED")
        self._connect, self._job_context, self._enabled = connect, job_context, enabled
        self._pid, self._owner = os.getpid(), get_ident()
        self._guard = RLock()
        self._active = None
        self._running = self._failed = False

    def _require_process(self):
        if os.getpid() != self._pid:
            raise RuntimeError("MARKET_CYCLE_PROCESS_CHANGED")
        if self._failed:
            raise MarketCycleShutdownFailed("MARKET_CYCLE_CONNECTIONS_FENCED")

    def __call__(self):
        with self._guard:
            self._require_process()
            if not self._enabled:
                if not self._running and get_ident() != self._owner:
                    raise RuntimeError("MARKET_CYCLE_CONNECTIONS_INACTIVE")
                return self._connect()
            if self._active is None:
                raise RuntimeError("MARKET_CYCLE_CONNECTIONS_INACTIVE")
            # Bind to this exact cycle before returning the lease. A delayed
            # caller cannot accidentally enter the next cycle's factory.
            return self._active()

    @contextmanager
    def cycle(self):
        with self._guard:
            self._require_process()
            if get_ident() != self._owner or self._running:
                raise RuntimeError("MARKET_CYCLE_OWNER_REQUIRED")
            self._running = True
        pool = None
        try:
            if self._enabled:
                # Eight public-read workers can each acquire their own budget
                # transaction. The synchronous owner does not lease while they
                # run, and its lifetime session lock is outside this adapter.
                pool = self._job_context(max_connections=8)
                with self._guard:
                    self._active = pool
            yield
        except BaseException as exc:
            if not isinstance(exc, Exception):
                with self._guard:
                    self._failed = True
            raise
        finally:
            with self._guard:
                self._active = None
            try:
                if pool is not None:
                    pool.close()
            except BaseException:  # noqa: BLE001 - unconfirmed cleanup is always process-fatal
                with self._guard:
                    self._failed = True
                raise MarketCycleShutdownFailed("MARKET_CYCLE_CLOSE_FAILED") from None
            finally:
                with self._guard:
                    self._running = False
