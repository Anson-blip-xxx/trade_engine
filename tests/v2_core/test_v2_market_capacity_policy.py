"""Isolated acceptance for the SANDBOX capacity allocation, never order risk."""

import json
from concurrent.futures import ThreadPoolExecutor
from configparser import ConfigParser
from pathlib import Path
from threading import Barrier

import pytest

from services.v2_shared_market import select_batch
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_shared_market import shared as shared_fixture
from v2_core.shared_market import AdmissionBudgetPolicy, HostBudget, MarketPolicy
from v2_core.state import BusinessState, StateKey

database = database_fixture
shared = shared_fixture


def capacity_patch():
    return json.loads(
        (
            Path(__file__).resolve().parents[2]
            / "deploy/v2-testnet/market-collector-policy-20261203.json"
        ).read_text()
    )


def test_bounded_eight_release_changes_capacity_not_freshness_quota_or_strategy():
    base = MarketPolicy(shared_weight_limit=2400, market_weight_limit=900)
    patch = capacity_patch()
    assert patch == {"batch_symbols": 32, "background_slots": 8, "interval_ms": 100}
    policy = MarketPolicy(**(base.values() | patch))
    assert policy.context_max_age_ms == base.context_max_age_ms == 90000
    assert policy.retry_seconds == base.retry_seconds == 30
    assert policy.market_weight_limit == base.market_weight_limit == 900
    assert policy.shared_weight_limit - policy.market_weight_limit == 1500
    assert policy.background_slots / policy.batch_symbols == 0.25
    config = ConfigParser(interpolation=None)
    config.read(
        Path(__file__).resolve().parents[2]
        / "deploy/v2-testnet/market-collector-capacity-20261203.conf"
    )
    assert config["Service"]["Environment"] == "V2_MARKET_COLLECT_WORKERS=8"
    assert config["Service"]["CPUQuota"] == "200%"
    assert config["Service"]["RestartSec"] == "10s"
    assert config["Unit"]["StartLimitIntervalSec"] == "0"


def test_larger_batch_keeps_urgent_priority_and_background_rotation():
    policy = MarketPolicy(**capacity_patch())
    names = [f"COIN{index:03d}USDT" for index in range(128)]
    urgent, heads, seen = names[-32:], {}, set()
    for cycle in range(16):
        observed = 86400000 + cycle * 60000
        now = observed + 3000
        expected_background = sorted(
            names, key=lambda name: (heads.get(name, {}).get("attempted", 0), name)
        )[:8]
        batch = select_batch(
            names,
            heads,
            observed=observed,
            now=now,
            policy=policy,
            urgent=urgent,
            movers=list(reversed(names)),
        )
        assert len(batch) == len(set(batch)) == 32
        assert batch[:8] == expected_background
        assert all(name in urgent for name in batch[8:])
        seen.update(batch)
        for name in batch:
            heads[name] = {"observed": observed, "attempted": now}
    assert seen == set(names)  # Fairness, NOT a wall-clock freshness assertion.


def test_collector_dropin_retries_with_backoff_without_permanent_start_limit():
    path = (
        Path(__file__).resolve().parents[2]
        / "deploy/v2-testnet/market-collector-capacity-20261201.conf"
    )
    config = ConfigParser(interpolation=None)
    config.read(path)
    assert config["Unit"]["StartLimitIntervalSec"] == "0"
    assert config["Service"]["Restart"] == "on-failure"
    assert config["Service"]["RestartSec"] == "10s"
    assert config["Service"]["CPUQuota"] == "200%"
    assert config["Service"]["Environment"] == "V2_MARKET_COLLECT_WORKERS=4"


def allocation(connect):
    market = MarketPolicy(shared_weight_limit=2400, market_weight_limit=900)
    reserve = AdmissionBudgetPolicy(
        admission_reserved_weight=120, market_reserved_weight=450
    ).validate_against(market)
    state = BusinessState(connect)
    for namespace, policy in (
        ("shared-market-policy", market),
        ("admission-budget-policy", reserve),
    ):
        outcome = state.change(
            StateKey(
                "BINANCE", "market-data", "SANDBOX", "FUTURES", namespace, "current"
            ),
            expected_version=0,
            request_key="qa-capacity-" + namespace,
            reason="QA_ONLY",
            payload=policy.values(),
        )
        assert outcome.code == "APPLIED"
    return market, reserve


def spend(budget, total):
    while total:
        weight = min(100, total)
        assert budget.permit(weight)
        total -= weight


@pytest.mark.parametrize("first", ["market", "admission"])
def test_capacity_preserves_management_and_both_noncritical_lanes(shared, first):
    market, reserve = allocation(shared)
    budgets = {
        lane: HostBudget(shared, environment="SANDBOX", lane=lane)
        for lane in ("market", "admission", "management")
    }
    if first == "market":
        spend(budgets["market"], 780)
        assert not budgets["market"].permit(1)
        spend(budgets["admission"], 120)
    else:
        spend(budgets["admission"], 450)
        assert not budgets["admission"].permit(1)
        spend(budgets["market"], 450)
    assert not budgets["admission"].permit(1)
    assert not budgets["market"].permit(1)
    # The prior allocation reserved 2000-550=1450 for management. It is
    # not borrowed to accelerate collection; the new reserve is 1500.
    assert market.shared_weight_limit - market.market_weight_limit >= 1450
    assert reserve.admission_reserved_weight == 120
    spend(budgets["management"], 1500)
    assert not budgets["management"].permit(1)
    with shared() as conn:
        assert conn.execute(
            "SELECT used_weight,market_weight FROM v2_egress_budgets "
            "WHERE host='demo-fapi.binance.com'"
        ).fetchone() == (2400, 900)


def test_eight_collectors_cannot_overdraw_atomic_host_or_management_reserve(shared):
    allocation(shared)
    barrier = Barrier(8)

    def request(_):
        barrier.wait(timeout=5)
        return HostBudget(shared, environment="SANDBOX", lane="market").permit(100)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(request, range(8)))
    assert results.count(True) == 7 and results.count(False) == 1
    market = HostBudget(shared, environment="SANDBOX", lane="market")
    assert market.permit(80) and not market.permit(1)
    spend(HostBudget(shared, environment="SANDBOX", lane="admission"), 120)
    spend(HostBudget(shared, environment="SANDBOX", lane="management"), 1500)
