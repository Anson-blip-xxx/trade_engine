"""Exact differential oracle for the per-call parse/format optimization.

The reference build body is frozen from 30a25b4, before the format cache.
It intentionally retains the old allocations and formatting, not the new
helper. Unchanged scope/indicator/envelope helpers remain shared: this test
targets the minute normalization algorithm, not an independent strategy.
"""

import json
from copy import deepcopy
from decimal import ROUND_HALF_EVEN, Context, Decimal, Inexact, localcontext
from itertools import pairwise
from random import Random

import pytest

from v2_core.evidence import canonical, digest
from v2_core.ingress import milliseconds
from v2_core.quant_indicators import MINUTE, Bar, decimal, smoothed
from v2_core.trend_structure import (
    _POSITIVE_FIELDS,
    CONTRACT,
    REQUIRED_BARS,
    TIMEFRAME_MINUTES,
    VERSION,
    WIDTH,
    _encoded,
    _scope,
    build_trend_structure,
    validate_trend_structure,
)


def frozen_reference(bars, *, symbol, environment, closed_at_ms):
    """Pre-change build body; never replace it with the optimized builder."""
    _scope(symbol, environment, closed_at_ms)
    if not isinstance(bars, (list, tuple)) or not 1 <= len(bars) <= 1440:
        raise ValueError("TREND_STRUCTURE_HISTORY_BOUND")
    with localcontext(Context(prec=60, rounding=ROUND_HALF_EVEN)):
        normalized, parsed_minutes, taker = [], [], {}
        numeric_cache = {}

        def parsed_number(value):
            if type(value) not in (str, int):
                return decimal(value)
            if value not in numeric_cache:
                numeric_cache[value] = decimal(value)
            return numeric_cache[value]

        for index, row in enumerate(bars):
            if not isinstance(row, dict) or set(row) != {
                "t",
                "o",
                "h",
                "l",
                "c",
                "v",
                "tbv",
            }:
                raise ValueError("TREND_STRUCTURE_BAR_FIELDS")
            opened = milliseconds(row["t"])
            if opened != closed_at_ms - (len(bars) - index) * MINUTE:
                raise ValueError("TREND_STRUCTURE_MINUTE_SEQUENCE")
            numbers = {
                key: parsed_number(row[key]) for key in ("o", "h", "l", "c", "v", "tbv")
            }
            buy = numbers["tbv"]
            if not 0 <= buy <= numbers["v"]:
                raise ValueError("TREND_STRUCTURE_TAKER_VOLUME")
            if not (
                Decimal("1e-18") <= numbers["l"] <= numbers["o"] <= numbers["h"]
                and numbers["l"] <= numbers["c"] <= numbers["h"]
            ):
                raise ValueError("TREND_STRUCTURE_OHLC")
            normalized.append(
                {
                    "t": opened,
                    **{key: format(value, "f") for key, value in numbers.items()},
                }
            )
            parsed_minutes.append({"t": opened, **numbers})
            taker[opened] = buy
        first_complete = (-parsed_minutes[0]["t"] % WIDTH) // MINUTE
        complete = []
        for index in range(
            first_complete,
            len(parsed_minutes) - TIMEFRAME_MINUTES + 1,
            TIMEFRAME_MINUTES,
        ):
            group = parsed_minutes[index : index + TIMEFRAME_MINUTES]
            complete.append(
                Bar(
                    group[0]["t"],
                    group[0]["o"],
                    max(bar["h"] for bar in group),
                    min(bar["l"] for bar in group),
                    group[-1]["c"],
                    sum((bar["v"] for bar in group), Decimal(0)),
                )
            )
        selected = complete[-REQUIRED_BARS:]
        result = {
            "version": VERSION,
            "status": "READY" if len(selected) == REQUIRED_BARS else "WARMUP",
            "source": "BINANCE_FUTURES",
            "symbol": symbol,
            "environment": environment,
            "closed_at_ms": closed_at_ms,
            "last_closed_at_ms": complete[-1].t + WIDTH if complete else None,
            "input_digest": digest(
                json.dumps(
                    {"bars": normalized},
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
            ),
            "input_bar_count": len(normalized),
            "complete_bar_count": len(complete),
            "indicator_bar_count": len(selected),
            "required_bars": REQUIRED_BARS,
            "excluded_partial_minutes": len(normalized)
            - len(complete) * TIMEFRAME_MINUTES,
            "contract": deepcopy(CONTRACT),
            "values": None,
        }
        if result["status"] == "WARMUP":
            return result
        current, previous = selected[-1], selected[-2]
        closes = [bar.c for bar in selected]
        fast, slow = (smoothed(closes, period) for period in (20, 60))
        with localcontext() as indicator_context:
            indicator_context.prec = 50
            ranges = [selected[0].h - selected[0].l] + [
                max(bar.h - bar.l, abs(bar.h - before.c), abs(bar.l - before.c))
                for before, bar in pairwise(selected)
            ]
            atr = smoothed(ranges, 14, wilder=True)[-1]
        prior20, swing, pullback = selected[-21:-1], selected[-6:-1], selected[-4:-1]
        prior_high, prior_low = (
            max(bar.h for bar in prior20),
            min(bar.l for bar in prior20),
        )
        mean_volume = sum((bar.v for bar in prior20), Decimal(0)) / 20
        buy_volume = sum(
            (taker[current.t + i * MINUTE] for i in range(TIMEFRAME_MINUTES)),
            Decimal(0),
        )
        values = {
            "open": current.o,
            "high": current.h,
            "low": current.l,
            "close": current.c,
            "volume": current.v,
            "previous_open": previous.o,
            "previous_high": previous.h,
            "previous_low": previous.l,
            "previous_close": previous.c,
            "ema20": fast[-1],
            "ema60": slow[-1],
            "previous_ema20": fast[-2],
            "previous_ema60": slow[-2],
            "ema20_slope": (fast[-1] - fast[-4]) / 3,
            "ema60_slope": (slow[-1] - slow[-4]) / 3,
            "atr": atr,
            "atr_pct": atr / current.c * 100,
            "prior20_high": prior_high,
            "prior20_low": prior_low,
            "prior20_mean_volume": mean_volume,
            "prior_swing_high": max(bar.h for bar in swing),
            "prior_swing_low": min(bar.l for bar in swing),
            "prior3_high": max(bar.h for bar in pullback),
            "prior3_low": min(bar.l for bar in pullback),
        }
        result["values"] = {
            **{
                key: _encoded(
                    value, preserve_nonzero=key in _POSITIVE_FIELDS or key == "atr"
                )
                for key, value in values.items()
            },
            "taker_buy_ratio": _encoded(buy_volume / current.v) if current.v else None,
            "volume_ratio": _encoded(current.v / mean_volume) if mean_volume else None,
            "prior3_touched_ema20_long": any(
                bar.l <= ema for bar, ema in zip(pullback, fast[-4:-1], strict=True)
            ),
            "prior3_touched_ema20_short": any(
                bar.h >= ema for bar, ema in zip(pullback, fast[-4:-1], strict=True)
            ),
            "breakout_long": current.c > prior_high,
            "breakout_short": current.c < prior_low,
        }
        return validate_trend_structure(
            result, symbol=symbol, environment=environment, closed_at_ms=closed_at_ms
        )


def random_minutes(*, seed=19, first=0, count=1440, representation="plain"):
    random = Random(seed)
    result = []
    for index in range(count):
        opened = Decimal(random.randrange(90000, 110000)) / 1000
        close = opened + Decimal(random.randrange(-20, 21)) / 1000
        volume = Decimal(random.randrange(0, 1000)) / 10
        numbers = {
            "o": opened,
            "h": max(opened, close) + Decimal(".02"),
            "l": min(opened, close) - Decimal(".02"),
            "c": close,
            "v": volume,
            "tbv": volume * random.randrange(11) / 10,
        }
        row = {"t": (first + index) * MINUTE}
        for field, value in numbers.items():
            if representation == "mixed" and index % 3 == 0:
                row[field] = value
            elif representation == "mixed" and value == int(value):
                row[field] = int(value)
            elif representation == "trailing":
                row[field] = format(value, ".8f")
            else:
                row[field] = format(value, "f")
        result.append(row)
    return result


def compare(rows, **overrides):
    arguments = {
        "symbol": "BTCUSDT",
        "environment": "SANDBOX",
        "closed_at_ms": rows[-1]["t"] + MINUTE,
        **overrides,
    }
    before = deepcopy(rows)
    expected = frozen_reference(rows, **arguments)
    actual = build_trend_structure(rows, **arguments)
    assert actual == expected
    assert canonical(actual).encode() == canonical(expected).encode()
    assert rows == before
    return actual


@pytest.mark.parametrize("seed", [7, 19, 101])
@pytest.mark.parametrize("first", [0, 1, 14])
@pytest.mark.parametrize("representation", ["plain", "trailing", "mixed"])
def test_random_complete_output_matches_frozen_reference(seed, first, representation):
    compare(random_minutes(seed=seed, first=first, representation=representation))


@pytest.mark.parametrize("count", [1, 14, 15, 1349, 1350, 1439, 1440])
@pytest.mark.parametrize("first", [0, 7, 14])
def test_warmup_and_partial_edges_match_frozen_reference(count, first):
    compare(random_minutes(count=count, first=first))


def test_equal_numeric_values_preserve_distinct_original_representations():
    rows = random_minutes()
    forms = ("100", "100.0", "100.00", "1e2", Decimal("100.000"), 100)
    for index, row in enumerate(rows):
        row.update(o=forms[index % len(forms)], c=forms[(index + 1) % len(forms)])
        row.update(l="99.0", h="101.00", v="-0.0", tbv=Decimal("-0.00"))
    original = compare(rows)
    for row in rows:
        row.update(o="100", c="100", l="99", h="101", v="0", tbv="0")
    normalized = compare(rows)
    assert original["values"] == normalized["values"]
    assert original["input_digest"] != normalized["input_digest"]


def test_local_cache_does_not_retain_input_or_skip_relationship_revalidation():
    rows = random_minutes()
    first = compare(rows)
    changed_row = next(row for row in rows if Decimal(row["v"]) > 0)
    changed_row["tbv"] = (
        "0"
        if Decimal(changed_row["tbv"]) == Decimal(changed_row["v"])
        else changed_row["v"]
    )
    changed = compare(rows)
    assert changed["input_digest"] != first["input_digest"]
    rows[-1]["tbv"] = "100000"
    for builder in (frozen_reference, build_trend_structure):
        with pytest.raises(ValueError, match="TREND_STRUCTURE_TAKER_VOLUME"):
            builder(
                rows,
                symbol="BTCUSDT",
                environment="SANDBOX",
                closed_at_ms=1440 * MINUTE,
            )


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0.1,
        [],
        {},
        "NaN",
        "Infinity",
        "-Infinity",
        "1e21",
        "1e-201",
        "not-a-number",
        "1" * 129,
        Decimal("NaN"),
        Decimal("1e201"),
    ],
)
@pytest.mark.parametrize("field", ["o", "tbv"])
def test_invalid_numbers_keep_original_exception_class_and_message(value, field):
    rows = random_minutes(count=15)
    rows[7][field] = value
    outcomes = []
    for builder in (frozen_reference, build_trend_structure):
        with pytest.raises(Exception) as caught:
            builder(
                rows, symbol="BTCUSDT", environment="SANDBOX", closed_at_ms=15 * MINUTE
            )
        outcomes.append((type(caught.value), str(caught.value)))
    assert outcomes[0] == outcomes[1]


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "extra",
        "time",
        "gap",
        "negative_flow",
        "excess_flow",
        "negative_volume",
        "low_zero",
        "reversed_ohlc",
        "empty",
        "too_long",
        "future",
    ],
)
def test_bad_rows_keep_original_exception_class_and_message(case):
    rows = random_minutes(count=15)
    at = 15 * MINUTE
    if case == "missing":
        rows[7].pop("h")
    elif case == "extra":
        rows[7]["x"] = "1"
    elif case == "time":
        rows[7]["t"] = True
    elif case == "gap":
        rows[7]["t"] += MINUTE
    elif case == "negative_flow":
        rows[7]["tbv"] = "-1"
    elif case == "excess_flow":
        rows[7]["tbv"] = "100000"
    elif case == "negative_volume":
        rows[7]["v"] = "-1"
    elif case == "low_zero":
        rows[7]["l"] = "0"
    elif case == "reversed_ohlc":
        rows[7]["c"] = "100000"
    elif case == "empty":
        rows = []
    elif case == "too_long":
        rows = random_minutes(count=1441)
        at = 1441 * MINUTE
    elif case == "future":
        at -= MINUTE
    outcomes = []
    for builder in (frozen_reference, build_trend_structure):
        with pytest.raises(Exception) as caught:
            builder(rows, symbol="BTCUSDT", environment="SANDBOX", closed_at_ms=at)
        outcomes.append((type(caught.value), str(caught.value)))
    assert outcomes[0] == outcomes[1]


def test_host_decimal_context_cannot_change_complete_output():
    rows = random_minutes(representation="mixed")
    expected = compare(rows)
    with localcontext() as context:
        context.prec = 4
        context.traps[Inexact] = True
        actual = compare(rows)
    assert canonical(actual) == canonical(expected)
