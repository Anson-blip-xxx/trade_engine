"""CPU work is reduced, not the archive's data-validation contract."""

import copy
import json
import random
from collections import Counter
from dataclasses import FrozenInstanceError, asdict
from decimal import ROUND_DOWN, ROUND_HALF_EVEN, Context, Inexact, localcontext

import pytest
from test_v2_strategy_market_reader import CLOSED, MINUTE, Client, bar, reader, row

import services.v2_strategy_market_reader as market
from v2_core.quant_indicators import Bar, decimal


def legacy_validate(bars, closed_at_ms):
    """Frozen pre-optimization validator, including its discarded Bar objects."""
    fields = frozenset({"t", "o", "h", "l", "c", "v", "tbv"})
    if type(bars) is not list or not 1 <= len(bars) <= 1440:
        raise ValueError("CANDLE_HISTORY_INCOMPLETE")
    with localcontext(Context(prec=60, rounding=ROUND_HALF_EVEN)):
        for index, item in enumerate(bars):
            if (
                type(item) is not dict
                or set(item) != fields
                or type(item["t"]) is not int
                or item["t"] != closed_at_ms - (len(bars) - index) * MINUTE
                or item["t"] < 0
                or any(type(item[key]) is not str for key in fields - {"t"})
            ):
                raise ValueError("CANDLE_ARCHIVE_BAR_INVALID")
            try:
                value = Bar(
                    **{key: item[key] for key in ("t", "o", "h", "l", "c", "v")}
                )
                taker = decimal(item["tbv"])
                if not 0 <= taker <= value.v:
                    raise ValueError("CANDLE_ARCHIVE_BAR_INVALID")
            except (ArithmeticError, ValueError):
                raise ValueError("CANDLE_ARCHIVE_BAR_INVALID") from None


def outcome(validate, bars, closed=CLOSED):
    try:
        validate(bars, closed)
    except (ArithmeticError, TypeError, ValueError) as exc:
        return type(exc), str(exc)
    return None


def from_rows(bars, **changes):
    return market._closed_market_bars_from_rows(
        **{
            "symbol": "BTCUSDT",
            "environment": "SANDBOX",
            "closed_at_ms": CLOSED,
            "available_at_ms": CLOSED + 7,
            "bars": bars,
            **changes,
        }
    )


def test_reader_avoids_full_json_round_trip_but_checks_each_raw_row(monkeypatch):
    calls = Counter()

    def count(name):
        original = getattr(market, name)

        def wrapped(*args, **kwargs):
            calls[name] += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(market, name, wrapped)

    for name in ("_json", "_encode_bars", "_validate_bars", "digest"):
        count(name)
    subject, _ = reader([row(CLOSED - offset * MINUTE) for offset in (2, 1)])
    facts = subject.read("BTCUSDT", closed_at_ms=CLOSED, minutes=2)
    assert calls == {"_json": 2, "_encode_bars": 1, "_validate_bars": 1, "digest": 2}
    public = market.ClosedMarketBars(**asdict(facts))
    assert facts == public
    assert calls["_json"] == 3  # The public constructor still parses strictly.


@pytest.mark.parametrize("length", [1, 2, 1440])
def test_validated_factory_is_byte_identical_and_detached(length):
    bars = [bar(CLOSED - offset * MINUTE) for offset in range(length, 0, -1)]
    facts = from_rows(bars)
    direct = market.ClosedMarketBars(
        "BTCUSDT", "SANDBOX", CLOSED, CLOSED + 7, json.dumps(bars, indent=2)
    )
    assert type(facts) is market.ClosedMarketBars
    assert asdict(facts) == asdict(direct)
    bars[0]["c"] = "123"
    facts.bars[0]["c"] = "456"
    assert facts == direct and facts.bars[0]["c"] == "10.5"
    with pytest.raises(FrozenInstanceError):
        facts.bars_json = "[]"


@pytest.mark.parametrize(
    "field,value",
    [
        (field, value)
        for field in ("o", "h", "l", "c", "v", "tbv")
        for value in (
            "NaN",
            "sNaN",
            "Infinity",
            "-Infinity",
            "1e21",
            "1e-201",
            "1e201",
            "1" * 129,
            "",
            "--1",
            "1.2.3",
            "-1",
            1,
            1.0,
            True,
            None,
            [],
            {},
        )
    ],
)
def test_numeric_rejections_match_original_validator(field, value):
    values = [bar(CLOSED - MINUTE, **{field: value})]
    before = outcome(legacy_validate, values)
    assert before is not None
    assert outcome(market._validate_bars, values) == before


@pytest.mark.parametrize(
    "changes",
    [
        {"l": "0"},
        {"l": "9e-19"},
        {"o": "8"},
        {"c": "12"},
        {"h": "9"},
        {"v": "-0.0001"},
        {"tbv": "8.00001"},
        {"t": True},
        {"t": CLOSED},
        {"t": -1},
        {"extra": "field"},
    ],
)
def test_relationships_and_time_still_checked_after_cache_hits(changes):
    values = [bar(CLOSED - 2 * MINUTE), bar(CLOSED - MINUTE, **changes)]
    assert outcome(market._validate_bars, values) == outcome(legacy_validate, values)
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_BAR_INVALID"):
        from_rows(values)


@pytest.mark.parametrize("values", [None, (), [], [None], [{}]])
def test_collection_shapes_match_original(values):
    assert outcome(market._validate_bars, values) == outcome(legacy_validate, values)


def test_deterministic_random_valid_and_mutated_rows_match_original():
    rng = random.Random(1203)
    for count in range(1, 41):
        values = []
        for index in range(count):
            low = rng.randrange(1, 10000)
            volume = rng.randrange(0, 10000)
            values.append(
                bar(
                    CLOSED - (count - index) * MINUTE,
                    o=str(low + 2),
                    h=str(low + 5),
                    l=str(low),
                    c=str(low + 3),
                    v=str(volume),
                    tbv=str(rng.randrange(volume + 1)),
                )
            )
        assert (
            outcome(market._validate_bars, values)
            == outcome(legacy_validate, values)
            is None
        )
        invalid = copy.deepcopy(values)
        invalid[rng.randrange(count)]["c"] = "100000"
        assert outcome(market._validate_bars, invalid) == outcome(
            legacy_validate, invalid
        )


def test_high_precision_and_hostile_ambient_context_match_original():
    values = [
        bar(
            CLOSED - offset * MINUTE,
            o="10." + "1234567890" * 10,
            c="10." + "1234567890" * 10,
            l="1e-18",
            h="1e20",
            v="1e20",
            tbv="-0e-200",
        )
        for offset in (2, 1)
    ]
    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        assert (
            outcome(market._validate_bars, values)
            == outcome(legacy_validate, values)
            is None
        )
        facts = from_rows(values)
        assert context.prec == 2 and context.traps[Inexact]
    assert facts.bars == values


def test_zero_and_numerically_equal_strings_are_exact_keyed_and_per_call(monkeypatch):
    seen = Counter()
    original = market.decimal

    def counted(value):
        seen[value] += 1
        return original(value)

    monkeypatch.setattr(market, "decimal", counted)
    values = [bar(CLOSED - offset * MINUTE, v="0", tbv="-0") for offset in (2, 1)]
    market._validate_bars(values, CLOSED)
    assert seen == {"10": 1, "11": 1, "9": 1, "10.5": 1, "0": 1, "-0": 1}
    market._validate_bars(values, CLOSED)
    assert set(seen.values()) == {2}  # No cache survives a new validation/read.


def test_cache_full_keeps_validating_uncached_values_and_does_not_evict(monkeypatch):
    seen = Counter()
    original = market.decimal

    def counted(value):
        seen[value] += 1
        return original(value)

    monkeypatch.setattr(market, "decimal", counted)
    monkeypatch.setattr(market, "_VALIDATION_DECIMAL_CACHE_LIMIT", 2)
    values = [bar(CLOSED - offset * MINUTE) for offset in (3, 2, 1)]
    market._validate_bars(values, CLOSED)
    assert seen == {"10": 1, "11": 1, "9": 3, "10.5": 3, "8": 3, "4": 3}
    values[-1]["tbv"] = "NaN"
    assert outcome(market._validate_bars, values) == outcome(legacy_validate, values)


def test_default_cache_bound_cannot_bypass_invalid_late_uncached_row():
    values = [
        bar(
            CLOSED - (1440 - index) * MINUTE,
            o=str(index * 10 + 2),
            h=str(index * 10 + 4),
            l=str(index * 10 + 1),
            c=str(index * 10 + 3),
            v=str(index * 10 + 5),
            tbv=str(index * 10 + 6),
        )
        for index in range(1440)
    ]
    for item in values:
        item["v"], item["tbv"] = item["tbv"], item["v"]
    assert (
        outcome(market._validate_bars, values)
        == outcome(legacy_validate, values)
        is None
    )
    values[-1]["tbv"] = "1e21"
    assert outcome(market._validate_bars, values) == outcome(legacy_validate, values)


@pytest.mark.parametrize(
    "change",
    [
        {"environment": "LIVE"},
        {"closed_at_ms": CLOSED + 1},
        {"available_at_ms": CLOSED - 1},
    ],
)
def test_internal_factory_still_checks_scope(change):
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_SCOPE"):
        from_rows([bar(CLOSED - MINUTE)], **change)


def test_factory_keeps_payload_limit_before_bar_error(monkeypatch):
    monkeypatch.setattr(market, "_MAX_PAYLOAD_BYTES", 1)
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_PAYLOAD_BOUND"):
        from_rows([bar(CLOSED - MINUTE, c="invalid")])


def test_public_constructor_still_rejects_duplicate_keys():
    encoded = json.dumps([bar(CLOSED - MINUTE)])
    encoded = encoded.replace('"c": "10.5"', '"c": "10.5", "c": "10.5"')
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_PAYLOAD_INVALID"):
        market.ClosedMarketBars("BTCUSDT", "SANDBOX", CLOSED, CLOSED, encoded)


def test_new_read_requeries_and_rechecks_changed_raw_rows():
    client = Client([row(CLOSED - MINUTE)])
    subject = market.ClosedMarketReader(client, clock_ms=lambda: CLOSED + 7)
    first = subject.read("BTCUSDT", closed_at_ms=CLOSED, minutes=1)
    client.rows = [row(CLOSED - MINUTE, c="10.6")]
    second = subject.read("BTCUSDT", closed_at_ms=CLOSED, minutes=1)
    assert first.bars[0]["c"] == "10.5" and second.bars[0]["c"] == "10.6"
    client.rows += [row(CLOSED - MINUTE, c="10.7")]
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_CONFLICT"):
        subject.read("BTCUSDT", closed_at_ms=CLOSED, minutes=1)
    assert len(client.calls) == 3
