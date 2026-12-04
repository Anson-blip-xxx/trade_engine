"""More S3 count headroom never buys extra wall-time or physical pages."""

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_history_recovery_share import scheduler
from tests.v2_core.test_v2_typed_hot_capacity import seed, tasks, worker
from tests.v2_core.test_v2_typed_hot_refresh import pure_queue

database = database_fixture


def test_s3_count_headroom_yields_immediately_after_prepared(monkeypatch):
    selected, _, discoveries, pages, claims, _ = pure_queue(
        monkeypatch, outcome="PREPARED"
    )
    selected.history_recovery_every = 10
    result = selected.run_once(
        400, hot_only=True, budget_ms=25000, stop_on_prepared=True
    )
    assert len(result) == len(claims) == 1
    assert len(discoveries) == len(pages) == 1


@pytest.mark.parametrize("budget_ms", [1000, 25000])
def test_s3_count_headroom_keeps_original_time_and_page_bounds(database, budget_ms):
    value = worker(database, deferred=True)
    value.source = "s3"
    with database() as conn:
        # The bounded historical UUID page must actually contain expired work;
        # a page occupied by live keys cannot promise a global history quota.
        history = seed(conn, 1000, expires=2, source="s3")
        live = seed(conn, 600, offset=10000, expires=90003, source="s3")
        tasks(conn, value.scope.consumer)
    selected = scheduler(value, 10)
    clock, attempted = [0.0], []
    selected.monotonic = lambda: clock[0]
    value.runtime._now = lambda: 3 + int(clock[0] * 1000)

    def consume(identity, **_):
        attempted.append(identity)
        clock[0] += 0.05
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    result = selected.run_once(400, hot_only=True, budget_ms=budget_ms)
    assert len(attempted) == len(set(attempted)) == len(result) <= 400
    assert clock[0] <= budget_ms / 1000 + 0.05
    assert selected.last_run_metrics["hot_discovery_rounds"] <= 4
    assert selected.last_run_metrics["hot_discovery_scanned"] <= 1200
    assert set(attempted) <= live | history
    assert set(attempted) & history
    if budget_ms == 25000:
        assert len(result) > 200  # Old count ceiling no longer idles capacity.
    else:
        assert len(result) <= 21
    with database() as conn:
        assert conn.execute(
            "SELECT count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
