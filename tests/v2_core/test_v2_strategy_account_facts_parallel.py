"""Two fresh GETs may overlap; position envelope and cleanup stay sequential."""

from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict
from threading import Barrier, Event, Lock, Thread
from threading import enumerate as threads

import pytest

from services.v2_testnet_daemon_entry import PrivateRatePermit
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_job_connections import pg_factory
from tests.v2_core.test_v2_strategy_account_facts import Harness, MemoryHTTP
from v2_core.session_lock import session_advisory_lock
from v2_core.transport import ExchangeTransportError

database = database_fixture

_WAVES = (
    frozenset({"/fapi/v3/account", "/fapi/v1/accountConfig"}),
    frozenset({"/fapi/v1/symbolConfig", "/fapi/v1/leverageBracket"}),
    frozenset({"/fapi/v1/premiumIndex", "/fapi/v1/ticker/bookTicker"}),
)


class ConcurrentHTTP(MemoryHTTP):
    def request(self, method, target, body=None, headers=None):
        monitor = self.owner.parallel_monitor
        path = target.split("?", 1)[0]
        with monitor["lock"]:
            assert monitor["transactions"] == 0
            monitor["active"].add(path)
            monitor["maximum"] = max(monitor["maximum"], len(monitor["active"]))
            monitor["events"].append(("start", path))
            if path == "/fapi/v3/positionRisk":
                assert len(monitor["active"]) == 1
        super().request(method, target, body=body, headers=headers)
        if path != "/fapi/v3/positionRisk":
            monitor["barriers"][path].wait(timeout=2)

    def close(self):
        monitor = self.owner.parallel_monitor
        with monitor["lock"]:
            monitor["active"].remove(self.path)
            monitor["events"].append(("end", self.path))


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_two_read_waves_have_identical_facts_and_no_network_transaction(
    monkeypatch, side
):
    h = Harness(monkeypatch, side=side)
    serial = h.collect()
    h.http_calls.clear()
    barriers = {}
    for pair in _WAVES:
        barrier = Barrier(2)
        barriers.update(dict.fromkeys(pair, barrier))
    h.parallel_monitor = {
        "lock": Lock(),
        "barriers": barriers,
        "active": set(),
        "events": [],
        "maximum": 0,
        "transactions": 0,
    }
    original_connect = h.connect

    @contextmanager
    def connect():
        with h.parallel_monitor["lock"]:
            h.parallel_monitor["transactions"] += 1
        try:
            with original_connect() as conn:
                yield conn
        finally:
            with h.parallel_monitor["lock"]:
                h.parallel_monitor["transactions"] -= 1

    h.connect = connect
    h.request._connection = h.public._connection = lambda host, timeout: ConcurrentHTTP(
        h, host, timeout
    )
    provider = h.provider(read_workers=2)
    parallel = h.collect(provider)
    assert asdict(parallel) == asdict(serial)
    assert provider.last_verified_account is not None
    monitor = h.parallel_monitor
    assert monitor["maximum"] == 2 and monitor["active"] == set()
    assert monitor["events"][:2] == [
        ("start", "/fapi/v3/positionRisk"),
        ("end", "/fapi/v3/positionRisk"),
    ]
    assert monitor["events"][-2:] == monitor["events"][:2]
    assert Counter(path for _, path in h.http_calls)["/fapi/v3/positionRisk"] == 2
    assert len(h.http_calls) == 8
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


@pytest.mark.parametrize("value", [None, True, 0, 3, "2", 2.0])
def test_read_workers_is_explicit_and_bounded_before_io(monkeypatch, value):
    h = Harness(monkeypatch)
    with pytest.raises(ValueError, match="STRATEGY_FACTS_READ_WORKERS_INVALID"):
        h.provider(read_workers=value)
    assert h.sql == h.http_calls == []


def test_parallel_reads_preserve_each_original_transport_quota_charge(monkeypatch):
    h = Harness(monkeypatch)

    class Budget:
        def __init__(self):
            self.lock, self.weights = Lock(), []

        def permit(self, weight):
            with self.lock:
                self.weights.append(weight)
            return True

    budget = Budget()
    h.request._permit = PrivateRatePermit(
        budget, entries=False, protection=False, exits=False
    )
    h.public.budget = budget
    h.collect(h.provider(read_workers=2))
    assert sorted(budget.weights) == [1, 1, 2, 5, 5, 5, 5, 5]
    assert all(method == "GET" for method, _ in h.http_calls)


@pytest.mark.parametrize("failure_path", sorted(_WAVES[0]))
def test_failed_wave_joins_other_started_read_before_returning_exception(
    monkeypatch, failure_path
):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    second_started, first_failed, release, completed = (Event() for _ in range(4))
    errors = []

    def block(path):
        if path in _WAVES[0] and path != failure_path:
            second_started.set()
            assert release.wait(timeout=3)
        if path == failure_path:
            assert second_started.wait(timeout=2)
            first_failed.set()
            raise ExchangeTransportError("EXCHANGE_RESPONSE_ERROR", status=503)

    def collect():
        try:
            h.collect(provider)
        except Exception as exc:  # noqa: BLE001 - assert the exact original exception below
            errors.append(exc)
        finally:
            completed.set()

    h.on_request = block
    owner = Thread(target=collect)
    owner.start()
    try:
        assert first_failed.wait(timeout=2)
        assert not completed.is_set() and owner.is_alive()
        assert provider.last_verified_account is None
    finally:
        release.set()
        owner.join(timeout=3)
    assert completed.is_set() and not owner.is_alive()
    assert len(errors) == 1 and type(errors[0]) is ExchangeTransportError
    assert str(errors[0]) == "EXCHANGE_RESPONSE_ERROR" and errors[0].status == 503
    assert provider.last_verified_account is None
    assert len(h.http_calls) == 3  # No later wave or final position read.
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


def test_parallel_database_leases_do_not_share_session_or_transaction(
    database, monkeypatch
):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    barrier, seen = Barrier(2), []
    with pg_factory(database) as connect:
        with session_advisory_lock(connect, "qa-strategy-facts-parallel") as held:
            assert held is True
            owner = next(iter(connect._all))

            def read():
                with connect() as conn:
                    seen.append(conn)
                    identity = conn.execute(
                        "SELECT pg_backend_pid(),txid_current()"
                    ).fetchone()
                    barrier.wait(timeout=3)
                    return identity

            first, second = provider._pair(read, (), ())
            assert first[0] != second[0] != owner.info.backend_pid != first[0]
            assert first[1] != second[1]
            assert len(connect._all) == 3
        seen.append(owner)
    assert len(seen) == 3 and all(conn.closed for conn in seen)
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


def test_parallel_quota_refusal_cannot_publish_or_continue_to_later_waves(monkeypatch):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    h.collect(provider)
    h.http_calls.clear()
    h.request._permit = lambda method, path: path != "/fapi/v3/account"
    with pytest.raises(ExchangeTransportError, match="QUOTA_DENIED"):
        h.collect(provider)
    assert provider.last_verified_account is None
    assert {path for _, path in h.http_calls} <= {
        "/fapi/v3/positionRisk",
        "/fapi/v1/accountConfig",
    }
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


def test_parallel_collection_keeps_single_owner_until_readers_join(monkeypatch):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    started, release = Event(), Event()
    errors = []

    def block(path):
        if path == "/fapi/v3/account":
            started.set()
            assert release.wait(timeout=3)

    def collect():
        try:
            h.collect(provider)
        except Exception as exc:  # noqa: BLE001 - propagate from the owner thread
            errors.append(exc)

    h.on_request = block
    owner = Thread(target=collect)
    owner.start()
    try:
        assert started.wait(timeout=2)
        with pytest.raises(ValueError, match="STRATEGY_FACTS_SINGLE_OWNER_REQUIRED"):
            h.collect(provider)
        assert provider.last_verified_account is None
    finally:
        release.set()
        owner.join(timeout=3)
    assert not owner.is_alive() and errors == []
    assert provider.last_verified_account is not None
    assert len(h.http_calls) == 8
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


@pytest.mark.parametrize("stop_kind", ["stop", "wall_deadline", "monotonic_deadline"])
def test_stop_or_deadline_in_parallel_wave_never_publishes_partial_facts(
    monkeypatch, stop_kind
):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    h.collect(provider)
    assert provider.last_verified_account is not None
    h.http_calls.clear()
    barrier = Barrier(2)

    def stop_wave(path):
        if path in _WAVES[0]:
            barrier.wait(timeout=2)
            if stop_kind == "stop":
                h.stop.stopped = True
            elif stop_kind == "wall_deadline":
                h.clock.value += 25001
            else:
                h.clock.elapsed += 25001

    h.on_request = stop_wave
    with pytest.raises(ValueError, match="STRATEGY_FACTS_(STOPPED|DEADLINE)"):
        h.collect(provider)
    assert provider.last_verified_account is None
    assert len(h.http_calls) == 3
    assert not any(thread.name.startswith("v2-strategy-facts") for thread in threads())


def test_parallel_position_envelope_and_policy_rechecks_are_not_cached(monkeypatch):
    h = Harness(monkeypatch)
    provider = h.provider(read_workers=2)
    h.collect(provider)
    h.http_calls.clear()
    h.change_profile = True
    with pytest.raises(ValueError, match="STRATEGY_FACTS_POLICY_CHANGED"):
        # Reset the harness's policy version transition for this new collection.
        h.profile_reads = 0
        h.collect(provider)
    assert len(h.http_calls) == 8 and provider.last_verified_account is None
    h.change_profile = False
    h.http_calls.clear()
    count = [0]

    def changing_positions():
        count[0] += 1
        return (
            []
            if count[0] == 1
            else [{"symbol": "ETHUSDT", "positionSide": "BOTH", "positionAmt": "1"}]
        )

    h.responses["/fapi/v3/positionRisk"] = changing_positions
    with pytest.raises(ValueError, match="STRATEGY_FACTS_POSITIONS_CHANGED"):
        h.collect(provider)
    assert len(h.http_calls) == 8 and provider.last_verified_account is None
