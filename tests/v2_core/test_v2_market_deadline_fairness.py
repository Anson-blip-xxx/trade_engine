"""Pure selection simulations; no quota, database, venue or execution writes."""

from collections import Counter
from copy import deepcopy
from itertools import pairwise

import pytest

from services.v2_shared_market import select_batch
from v2_core.shared_market import MarketPolicy

NOW = 86_400_000
BACKGROUND = [f"BG{number}USDT" for number in range(4)]


def scene(extra, *, batch_symbols=16):
    policy = MarketPolicy(batch_symbols=batch_symbols, regime_symbols=("BTCUSDT",))
    universe = [*BACKGROUND, "BTCUSDT", *extra]
    heads = {
        target: {"observed": NOW - 60_000, "attempted": NOW - 60_000}
        for target in universe
    }
    for target in BACKGROUND:
        heads[target]["attempted"] = NOW - 600_000
    heads["BTCUSDT"]["observed"] = NOW
    return universe, heads, policy


def pick(universe, heads, policy, *, urgent=(), movers=(), now=NOW, observed=NOW):
    return select_batch(
        universe,
        heads,
        observed=observed,
        now=now,
        policy=policy,
        urgent=urgent,
        movers=movers,
    )


def test_background_then_regime_held_tv_demand_stay_ahead_of_expired_symbols():
    urgent = ["HELDUSDT", "TVUSDT", "DEMANDUSDT"]
    universe, heads, policy = scene([*urgent, "OLDUSDT", "HOTUSDT"], batch_symbols=10)
    heads["BTCUSDT"]["observed"] = NOW - 60_000
    heads["OLDUSDT"]["observed"] = NOW - 600_000
    assert pick(universe, heads, policy, urgent=urgent, movers=["HOTUSDT"]) == [
        *BACKGROUND,
        "BTCUSDT",
        *urgent,
        "OLDUSDT",
        "HOTUSDT",
    ]


def test_expired_uses_observation_then_attempt_then_symbol_not_heat_rank():
    extra = ["DUSDT", "AUSDT", "CUSDT", "BUSDT", "HOTUSDT"]
    universe, heads, policy = scene(extra, batch_symbols=8)
    heads["AUSDT"] = {"observed": NOW - 240_000, "attempted": NOW - 40_000}
    heads["BUSDT"] = {"observed": NOW - 180_000, "attempted": NOW - 80_000}
    heads["CUSDT"] = {"observed": NOW - 240_000, "attempted": NOW - 70_000}
    heads["DUSDT"] = dict(heads["CUSDT"])
    before = deepcopy(heads)
    assert pick(universe, heads, policy, movers=["HOTUSDT", "BUSDT", "AUSDT"]) == [
        *BACKGROUND,
        "CUSDT",
        "DUSDT",
        "AUSDT",
        "BUSDT",
    ]
    assert heads == before


@pytest.mark.parametrize("age,first", [(89_999, "HOTUSDT"), (90_000, "EDGEUSDT")])
def test_existing_freshness_deadline_not_a_new_threshold(age, first):
    universe, heads, policy = scene(["EDGEUSDT", "HOTUSDT"], batch_symbols=5)
    heads["EDGEUSDT"]["observed"] = NOW - age
    assert pick(universe, heads, policy, movers=["HOTUSDT", "EDGEUSDT"])[4] == first


def test_fresh_movers_keep_their_original_order():
    movers = ["HOT3USDT", "HOT1USDT", "HOT2USDT"]
    universe, heads, policy = scene(movers, batch_symbols=7)
    assert pick(universe, heads, policy, movers=movers) == [*BACKGROUND, *movers]


def test_failed_retry_and_already_current_heads_cannot_jump_ahead_by_old_age():
    universe, heads, policy = scene(["FAILEDUSDT", "OLDUSDT", "CURRENTUSDT"])
    heads["FAILEDUSDT"] = {"observed": 0, "attempted": NOW - 29_999}
    heads["OLDUSDT"]["observed"] = NOW - 180_000
    heads["CURRENTUSDT"]["observed"] = NOW
    selected = pick(
        universe,
        heads,
        policy,
        urgent=["FAILEDUSDT", "CURRENTUSDT"],
        movers=["FAILEDUSDT", "CURRENTUSDT"],
    )
    assert selected == [*BACKGROUND, "OLDUSDT"]
    heads["FAILEDUSDT"]["attempted"] -= 1
    assert "FAILEDUSDT" in pick(universe, heads, policy)


def test_background_reservation_survives_an_urgent_flood_without_duplicates():
    urgent = [f"TV{number}USDT" for number in range(30)]
    universe, heads, policy = scene(urgent)
    selected = pick(universe, heads, policy, urgent=[*urgent, *urgent, "OUTSIDEUSDT"])
    assert selected[:4] == BACKGROUND
    assert selected[4:] == urgent[:12]
    assert len(selected) == len(set(selected)) == 16


def simulate_hot_minutes(*, tick_ms, minutes=10):
    """Finite deterministic service model, not a production SLA or venue test."""
    universe = ["BTCUSDT", *[f"ASSET{number:03}USDT" for number in range(527)]]
    policy = MarketPolicy(regime_symbols=("BTCUSDT",))
    heads = {
        target: {"observed": NOW - 60_000, "attempted": NOW - 100_000}
        for target in universe
    }
    counts, last, gaps = Counter(), {}, []
    max_age = 0
    for elapsed in range(0, minutes * 60_000, tick_ms):
        now = NOW + 2000 + elapsed
        observed = (now - 2000) // 60_000 * 60_000
        selected = pick(
            universe,
            heads,
            policy,
            now=now,
            observed=observed,
            urgent=universe[1:5],
            movers=universe[1:480],  # The same large hot list wins each new minute.
        )
        assert len(selected) == len(set(selected)) <= policy.batch_symbols
        for target in selected:
            assert heads[target]["observed"] < observed
            assert now - heads[target]["attempted"] >= policy.retry_seconds * 1000
            if target in last:
                gaps.append(now - last[target])
            heads[target] = {"observed": observed, "attempted": now}
            last[target] = now
            counts[target] += 1
        if elapsed >= 180_000:
            max_age = max(
                max_age, max(now - head["observed"] for head in heads.values())
            )
    return universe, policy, counts, gaps, max_age


def test_repeated_hot_minutes_do_not_starve_tail_at_feasible_capacity():
    universe, policy, counts, gaps, _ = simulate_hot_minutes(tick_ms=1500)
    assert policy.batch_symbols * 60_000 / 1500 > len(universe)
    assert set(counts) == set(universe)
    assert min(counts.values()) == 10
    assert max(gaps) <= 60_000


def test_aging_reduces_tail_but_does_not_claim_freshness_under_overload():
    universe, policy, counts, gaps, max_age = simulate_hot_minutes(tick_ms=3000)
    assert policy.batch_symbols * 60_000 / 3000 < len(universe)
    assert set(counts) == set(universe) and min(counts.values()) >= 5
    assert max(gaps) <= 120_000
    assert policy.context_max_age_ms < max_age <= 180_000


def test_repeated_failed_symbol_obeys_retry_delay_without_stalling_healthy_work():
    universe = ["BTCUSDT", "FAILEDUSDT", *[f"HEALTHY{n}USDT" for n in range(63)]]
    policy = MarketPolicy(regime_symbols=("BTCUSDT",))
    heads, failures, healthy = {}, [], set()
    for elapsed in range(0, 90_000, 1000):
        now = NOW + 2000 + elapsed
        observed = (now - 2000) // 60_000 * 60_000
        selected = pick(
            universe,
            heads,
            policy,
            now=now,
            observed=observed,
            urgent=["FAILEDUSDT"],
            movers=list(reversed(universe)),
        )
        for target in selected:
            if target == "FAILEDUSDT":
                failures.append(now)
                heads[target] = {"observed": 0, "attempted": now}
            else:
                healthy.add(target)
                heads[target] = {"observed": observed, "attempted": now}
    assert len(failures) == 3
    assert all(after - before >= 30_000 for before, after in pairwise(failures))
    assert healthy == set(universe) - {"FAILEDUSDT"}
