"""Isolated acceptance for the SANDBOX capacity allocation, never order risk."""

import pytest

from tests.v2_core.test_v2_shared_market import shared as shared_fixture
from tests.support.v2_admission import database as database_fixture
from v2_core.shared_market import AdmissionBudgetPolicy, HostBudget, MarketPolicy
from v2_core.state import BusinessState, StateKey

database = database_fixture
shared = shared_fixture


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
            StateKey("BINANCE", "market-data", "SANDBOX", "FUTURES", namespace, "current"),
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
