"""Frozen cached-validator oracle: less loop overhead, identical validation."""

from collections import Counter
from copy import deepcopy
from decimal import ROUND_DOWN, ROUND_HALF_EVEN, Context, Decimal, Inexact, localcontext
from random import Random

import pytest

import services.v2_strategy_market_reader as market

CLOSED = 1800000000000
MINUTE = 60000


def original_validate(bars, closed_at_ms):
    """Exact pre-change validator, including its per-call Decimal byte cache."""
    if type(bars) is not list or not 1 <= len(bars) <= 1440:
        raise ValueError("CANDLE_HISTORY_INCOMPLETE")
    parsed = {}

    def number(value):
        result = parsed.get(value)
        if result is None:
            result = market.decimal(value)
            if len(parsed) < market._VALIDATION_DECIMAL_CACHE_LIMIT:
                parsed[value] = result
        return result

    with localcontext(Context(prec=60, rounding=ROUND_HALF_EVEN)):
        for index, row in enumerate(bars):
            if (
                type(row) is not dict
                or set(row) != market._BAR_FIELDS
                or type(row["t"]) is not int
                or row["t"] != closed_at_ms - (len(bars) - index) * MINUTE
                or not 0 <= row["t"] <= 2**53 - 1
                or any(type(row[key]) is not str for key in market._NUMERIC_FIELDS)
            ):
                raise ValueError("CANDLE_ARCHIVE_BAR_INVALID")
            try:
                opened, high, low, close, volume = (
                    number(row[key]) for key in ("o", "h", "l", "c", "v")
                )
                if (
                    not (
                        market._MIN_PRICE <= low <= opened <= high
                        and low <= close <= high
                    )
                    or volume < 0
                ):
                    raise ValueError("CANDLE_ARCHIVE_BAR_INVALID")
                taker = number(row["tbv"])
                if not 0 <= taker <= volume:
                    raise ValueError("CANDLE_ARCHIVE_BAR_INVALID")
            except (ArithmeticError, ValueError):
                raise ValueError("CANDLE_ARCHIVE_BAR_INVALID") from None


def rows(count=2, *, unique=False):
    return [
        {
            "t": CLOSED - (count - index) * MINUTE,
            "o": str(index * 10 + 12) if unique else "12",
            "h": str(index * 10 + 14) if unique else "14",
            "l": str(index * 10 + 11) if unique else "11",
            "c": str(index * 10 + 13) if unique else "13",
            "v": str(index * 10 + 16) if unique else "16",
            "tbv": str(index * 10 + 15) if unique else "15",
        }
        for index in range(count)
    ]


def outcome(validate, values, closed=CLOSED):
    try:
        validate(values, closed)
    except Exception as exc:  # noqa: BLE001 - compare exact legacy error behavior
        return type(exc), str(exc)
    return None


@pytest.mark.parametrize("count", [1, 2, 15, 1440])
@pytest.mark.parametrize("unique", [False, True])
def test_all_valid_history_shapes_match_frozen_validator(count, unique):
    values = rows(count, unique=unique)
    before = deepcopy(values)
    assert (
        outcome(market._validate_bars, values)
        == outcome(original_validate, values)
        is None
    )
    assert values == before


@pytest.mark.parametrize("field", ["o", "h", "l", "c", "v", "tbv"])
@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        1,
        1.0,
        Decimal(1),
        [],
        {},
        "",
        "--1",
        "1.2.3",
        "NaN",
        "sNaN",
        "Infinity",
        "-Infinity",
        "1e21",
        "1e-201",
        "1e201",
        "1" * 129,
        "-1",
        "-0",
        "0",
        "0.0",
        "1e-18",
        "1e20",
    ],
)
def test_all_numeric_field_rejections_and_boundaries_match(field, value):
    values = rows()
    values[-1][field] = value
    assert outcome(market._validate_bars, values) == outcome(original_validate, values)


@pytest.mark.parametrize("field", ["t", "o", "h", "l", "c", "v", "tbv"])
@pytest.mark.parametrize("mutation", ["remove", "replace", "add"])
def test_exact_key_set_is_unchanged(field, mutation):
    values = rows()
    if mutation != "add":
        del values[-1][field]
    if mutation != "remove":
        values[-1]["unknown"] = "value"
    assert outcome(market._validate_bars, values) == outcome(original_validate, values)


@pytest.mark.parametrize("values", [None, (), [], [None], [{}], [()], rows(1441)])
def test_outer_shapes_have_identical_errors(values):
    assert outcome(market._validate_bars, values) == outcome(original_validate, values)


@pytest.mark.parametrize("timestamp", [-1, 0, 2**53 - 1, 2**53, True, None, 1.0, "0"])
def test_timestamp_bounds_and_types_match(timestamp):
    values = rows(1)
    values[0]["t"] = timestamp
    closed = timestamp + MINUTE if type(timestamp) in (int, float) else CLOSED
    assert outcome(market._validate_bars, values, closed) == outcome(
        original_validate, values, closed
    )


@pytest.mark.parametrize(
    "closed", [None, "0", True, CLOSED + 1, float(CLOSED), Decimal(CLOSED)]
)
def test_private_validator_closed_argument_behavior_is_not_broadened(closed):
    values = rows()
    assert outcome(market._validate_bars, values, closed) == outcome(
        original_validate, values, closed
    )


@pytest.mark.parametrize("limit", [0, 1, 2, 8, 4096])
def test_decimal_cache_limit_order_and_new_call_lifetime_match(monkeypatch, limit):
    seen, decimal = [], market.decimal

    def counted(value):
        seen.append(value)
        return decimal(value)

    monkeypatch.setattr(market, "decimal", counted)
    monkeypatch.setattr(market, "_VALIDATION_DECIMAL_CACHE_LIMIT", limit)
    values = rows(15)
    values[-1]["tbv"] = "-0"
    original_validate(values, CLOSED)
    expected = list(seen)
    seen.clear()
    for _ in range(2):
        market._validate_bars(values, CLOSED)
    assert seen == expected + expected
    assert Counter(seen) == Counter(
        {key: count * 2 for key, count in Counter(expected).items()}
    )


def test_row_relationships_and_late_uncached_corruption_still_validate():
    values = rows(1440, unique=True)
    assert (
        outcome(market._validate_bars, values)
        == outcome(original_validate, values)
        is None
    )
    for field, value in (
        ("h", "1"),
        ("l", "1e-19"),
        ("tbv", "999999"),
        ("v", "-0.1"),
        ("c", "1e21"),
    ):
        broken = deepcopy(values)
        broken[-1][field] = value
        assert outcome(market._validate_bars, broken) == outcome(
            original_validate, broken
        )
        assert outcome(market._validate_bars, broken) is not None


def test_hostile_ambient_decimal_context_and_exact_precision_are_preserved():
    values = rows()
    for row in values:
        row.update(
            o="10." + "1234567890" * 10,
            c="10." + "1234567890" * 10,
            l="1e-18",
            h="1e20",
            v="1e20",
            tbv="-0e-200",
        )
    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        assert (
            outcome(market._validate_bars, values)
            == outcome(original_validate, values)
            is None
        )
        assert (
            context.prec == 2
            and context.rounding == ROUND_DOWN
            and context.traps[Inexact]
        )


def test_deterministic_mixed_valid_and_invalid_histories_match_exact_oracle():
    rng = Random(1204)
    for _ in range(160):
        count = rng.randrange(1, 80)
        values = rows(count, unique=bool(rng.randrange(2)))
        target = values[rng.randrange(count)]
        field = rng.choice(["t", "o", "h", "l", "c", "v", "tbv"])
        choice = rng.randrange(5)
        if choice == 0:
            del target[field]
        elif choice == 1:
            target[field] = rng.choice([None, True, 0, "NaN", "1e-201", "-0"])
        elif choice == 2:
            target["unknown"] = "x"
        assert outcome(market._validate_bars, values) == outcome(
            original_validate, values
        )
