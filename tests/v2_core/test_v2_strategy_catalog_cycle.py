"""Finite producer capacity; page transactions remain the single-page fence."""

from contextlib import contextmanager
from threading import Event

import pytest

from services import v2_strategy_catalog_scan as module
from services.v2_execution_guard import create_execution_guard
from services.v2_strategy_catalog_scan import _CLOCK, _WINDOW, scan_catalog_cycle
from tests.v2_core.test_v2_strategy_catalog_scan import (
    advance_catalog,
    database,
    fenced,
    now,
    setup,
)
from tests.v2_core.test_v2_strategy_prepare import at_database_time

__all__ = ["database", "fenced"]


def cycle(fenced, selected, *, connect=None, guard=None, **changes):
    return scan_catalog_cycle(
        fenced.admin if connect is None else connect,
        binding=selected.producer.binding,
        instance_id=selected.producer.instance_id,
        guard=guard
        or create_execution_guard(fenced.admin, **selected.producer.binding.guard_args),
        stop=changes.pop("stop", Event()),
        **changes,
    )


def simulated_pages(monkeypatch, *, size=528, stop=None):
    symbols = [f"T{index:04d}USDT" for index in range(size)]
    state = {"before": None, "calls": [], "window": _WINDOW}

    def page(_connect, **kwargs):
        state["calls"].append(kwargs)
        selected, after, completed = module._page(
            symbols, state["before"], state["window"], kwargs["limit"]
        )
        state["before"] = state["window"], after, completed
        if stop is not None:
            stop.set()
        return {
            "status": "COMPLETED" if completed else "MORE",
            "signals": selected,
            "window_ms": state["window"],
            "eligible_contracts": len(symbols),
            "execution_authorized": False,
        }

    monkeypatch.setattr(module, "scan_catalog", page)
    return state, symbols


def pure_cycle(**changes):
    return scan_catalog_cycle(
        None,
        binding=None,
        instance_id=None,
        guard=None,
        stop=changes.pop("stop", Event()),
        **changes,
    )


def test_pure_cycle_covers_528_in_six_independent_hundred_pages(monkeypatch):
    state, symbols = simulated_pages(monkeypatch)
    result = pure_cycle(clock=lambda: 0)
    assert result["signals"] == symbols
    assert result["pages"] == 6
    assert result["cycle_stop_reason"] == "COMPLETED"
    assert {call["limit"] for call in state["calls"]} == {100}
    assert not result["execution_authorized"]
    assert pure_cycle(clock=lambda: 0)["signals"] == []
    assert len(state["calls"]) == 7


def test_pure_budget_resumes_cursor_without_restarting_prefix(monkeypatch):
    state, symbols = simulated_pages(monkeypatch)
    ticks = iter([0, 2])
    first = pure_cycle(clock=lambda: next(ticks))
    assert first["signals"] == symbols[:100]
    assert first["status"] == "MORE"
    assert first["pages"] == 1
    assert first["cycle_stop_reason"] == "TIME_BUDGET"
    second = pure_cycle(clock=lambda: 2)
    assert second["signals"] == symbols[100:]
    assert second["pages"] == 5
    assert state["before"][2] is True


def test_pure_physical_page_limit_is_independent_of_page_size(monkeypatch):
    state, symbols = simulated_pages(monkeypatch)
    result = pure_cycle(clock=lambda: 0, limit=40)
    assert result["signals"] == symbols[:240]
    assert result["pages"] == len(state["calls"]) == 6
    assert result["cycle_stop_reason"] == "PAGE_LIMIT"
    assert result["status"] == "MORE"


def test_pure_stop_between_pages_does_not_discard_committed_progress(monkeypatch):
    stop = Event()
    state, symbols = simulated_pages(monkeypatch, stop=stop)
    result = pure_cycle(clock=lambda: 0, stop=stop)
    assert result["signals"] == symbols[:100]
    assert result["status"] == result["cycle_stop_reason"] == "STOPPED"
    assert len(state["calls"]) == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"max_pages": 0},
        {"max_pages": 7},
        {"max_pages": True},
        {"budget_ms": 0},
        {"budget_ms": 2001},
        {"budget_ms": True},
        {"clock": None},
    ],
)
def test_pure_cycle_bounds_are_validated_before_page_or_connection(
    monkeypatch, changes
):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid cycle accessed a page")

    monkeypatch.setattr(module, "scan_catalog", forbidden)
    with pytest.raises(ValueError, match="STRATEGY_SCAN_CYCLE_CONFIG_REQUIRED"):
        pure_cycle(**changes)


def test_cycle_real_528_signals_six_transactions_no_same_window_wrap(fenced):
    symbols = [f"T{index:04d}USDT" for index in range(528)]
    selected = setup(fenced, symbols)
    window = (now(fenced.admin) // _WINDOW + 1) * _WINDOW
    connect = advance_catalog(fenced, window + 10)
    transactions = []

    @contextmanager
    def counted():
        transactions.append(True)
        with connect() as conn:
            yield conn

    result = cycle(fenced, selected, connect=counted, clock=lambda: 0)
    assert result["pages"] == len(transactions) == 6
    assert result["status"] == result["cycle_stop_reason"] == "COMPLETED"
    assert len(set(result["signals"])) == 528
    assert result["window_ids"] == [window]
    assert cycle(fenced, selected, connect=counted)["signals"] == []
    assert len(transactions) == 7
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT after_symbol,completed FROM v2_strategy_scan_cursors"
        ).fetchone() == (symbols[-1], True)
        assert conn.execute(
            "SELECT count(*),count(DISTINCT snapshot->>'symbol') "
            "FROM v2_inbound_signals WHERE source='quant'"
        ).fetchone() == (528, 528)
        assert conn.execute("SELECT count(*) FROM v2_orders").fetchone() == (0,)


def test_cycle_real_budget_commits_first_page_and_resumes_tail(fenced):
    symbols = [f"T{index:04d}USDT" for index in range(250)]
    selected = setup(fenced, symbols)
    connect = advance_catalog(fenced, (now(fenced.admin) // _WINDOW + 1) * _WINDOW + 10)
    ticks = iter([0, 2])
    first = cycle(fenced, selected, connect=connect, clock=lambda: next(ticks))
    assert first["pages"] == 1
    assert first["cycle_stop_reason"] == "TIME_BUDGET"
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT after_symbol,completed FROM v2_strategy_scan_cursors"
        ).fetchone() == (symbols[99], False)
    second = cycle(fenced, selected, connect=connect, clock=lambda: 0)
    assert second["pages"] == 2
    assert second["status"] == "COMPLETED"
    assert len(set(first["signals"] + second["signals"])) == 250


def test_cycle_window_boundary_keeps_tail_fresh_and_never_wraps(fenced):
    symbols = [f"T{index:04d}USDT" for index in range(250)]
    selected = setup(fenced, symbols)
    window = (now(fenced.admin) // _WINDOW + 1) * _WINDOW
    advance_catalog(fenced, window + 10)
    pages = []

    @contextmanager
    def crossing():
        tick = window + (10 if not pages else _WINDOW + 10)
        pages.append(tick)
        with at_database_time(fenced.admin, tick)() as conn:
            yield conn

    result = cycle(
        fenced,
        selected,
        connect=crossing,
        catalog_max_age_ms=7200000,
        clock=lambda: 0,
    )
    assert result["pages"] == 3
    assert result["window_ids"] == [window, window + _WINDOW]
    assert result["completion_scope"] == "CATALOG_ROTATION_NOT_WINDOW_COVERAGE"
    with fenced.admin() as conn:
        rows = conn.execute(
            "SELECT snapshot->>'symbol',snapshot FROM v2_inbound_signals "
            "WHERE source='quant' ORDER BY snapshot->>'symbol'"
        ).fetchall()
    assert [row[0] for row in rows] == symbols
    for index, (_, snapshot) in enumerate(rows):
        expected_window = window if index < 100 else window + _WINDOW
        assert snapshot["observed_at"] == expected_window
        assert snapshot["expires_at_ms"] == expected_window + _WINDOW


def test_cycle_expiring_second_page_rolls_back_only_that_page(fenced):
    symbols = [f"T{index:04d}USDT" for index in range(250)]
    selected = setup(fenced, symbols)
    window = (now(fenced.admin) // _WINDOW + 1) * _WINDOW
    advance_catalog(fenced, window + 10)
    pages = []

    @contextmanager
    def expiring():
        pages.append(True)
        with fenced.admin() as conn:
            clock_calls = []

            class Connection:
                def __getattr__(self, name):
                    return getattr(conn, name)

                def execute(self, query, *args, **kwargs):
                    if query == _CLOCK:
                        expired = len(pages) == 2 and bool(clock_calls)
                        clock_calls.append(True)
                        tick = window + (_WINDOW if expired else 10)
                        return conn.execute("SELECT %s::bigint", (tick,))
                    return conn.execute(query, *args, **kwargs)

            yield Connection()

    with pytest.raises(ValueError, match="STRATEGY_SCAN_WINDOW_EXPIRED"):
        cycle(fenced, selected, connect=expiring, clock=lambda: 0)
    assert len(pages) == 2
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT after_symbol,completed FROM v2_strategy_scan_cursors"
        ).fetchone() == (symbols[99], False)
        assert conn.execute(
            "SELECT count(*) FROM v2_inbound_signals WHERE source='quant'"
        ).fetchone() == (100,)
    fresh = advance_catalog(fenced, window + _WINDOW + 10)
    result = cycle(fenced, selected, connect=fresh, clock=lambda: 0)
    assert result["pages"] == 2
    assert len(result["signals"]) == 150


def test_cycle_checks_manage_authority_again_for_each_page(fenced):
    selected = setup(fenced, [f"T{index:04d}USDT" for index in range(250)])
    delegate = selected.producer.guard
    calls = []

    class Guard:
        _args = selected.producer.binding.guard_args

        def require_transaction(self, conn, **kwargs):
            calls.append(kwargs["operation"])
            if len(calls) == 2:
                raise ValueError("synthetic MANAGE authority revoked")
            return delegate.require_transaction(conn, **kwargs)

    with pytest.raises(ValueError, match="authority revoked"):
        cycle(fenced, selected, guard=Guard(), clock=lambda: 0)
    assert calls == ["MANAGE", "MANAGE"]
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT count(*) FROM v2_inbound_signals WHERE source='quant'"
        ).fetchone() == (100,)
