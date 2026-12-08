import json

import pytest
from market_fakes import Budget, MarketHTTP

from services.v2_directional_exit_market import BinanceDirectionalExitMarket
from tests.v2_core.test_v2_directional_exit_market import Market, provider
from v2_core.public_market import BinancePublicMarket, PublicMarketError

NOW = 86400000


def mark_provider(payload=None, *, ticks=(NOW, NOW), max_skew_ms=5000):
    market = Market()
    if payload is not None:
        market.mutate = lambda path, value: payload
    clock = iter(ticks)
    observer = BinanceDirectionalExitMarket(
        market,
        environment="SANDBOX",
        clock_ms=lambda: next(clock),
        exit_fee_rate=".0004",
        max_skew_ms=max_skew_ms,
    )
    return observer, market


def test_mark_observation_is_one_bounded_testnet_get_with_exact_exchange_time():
    premium = {
        "symbol": "BTCUSDT",
        "markPrice": "100.2500",
        "time": NOW - 250,
    }
    budget, http = Budget(), MarketHTTP(raw=json.dumps(premium).encode())
    client = BinancePublicMarket(
        environment="SANDBOX",
        budget=budget,
        enabled=True,
        connection_factory=http,
    )
    result = provider(client).mark_observation("BTCUSDT")
    assert result == {
        "symbol": "BTCUSDT",
        "environment": "SANDBOX",
        "mark_price": "100.25",
        "exit_fee_rate": "0.0004",
        "observed_at_ms": NOW - 250,
        "source": "binance-public-exit-mark-v1",
    }
    assert budget.weights == [1]
    assert len(http.calls) == http.closed == 1
    host, timeout, method, target, _headers = http.calls[0]
    assert (host, timeout, method, target) == (
        "demo-fapi.binance.com",
        5,
        "GET",
        "/fapi/v1/premiumIndex?symbol=BTCUSDT",
    )


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {},
        {"symbol": "ETHUSDT", "markPrice": "100", "time": NOW},
        {"symbol": "btcusdt", "markPrice": "100", "time": NOW},
        {"symbol": "BTCUSDT", "time": NOW},
        {"symbol": "BTCUSDT", "markPrice": "100"},
    ],
)
def test_malformed_or_wrong_symbol_mark_observation_fails_closed(payload):
    observer, market = mark_provider(payload)
    with pytest.raises(ValueError):
        observer.mark_observation("BTCUSDT")
    assert market.calls == [("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"})]


@pytest.mark.parametrize(
    "mark",
    [None, True, 100, 100.5, "", "0", "-1", "NaN", "Infinity", "1e20", "1e-19"],
)
def test_mark_must_be_a_positive_exact_ledger_amount(mark):
    observer, _ = mark_provider({"symbol": "BTCUSDT", "markPrice": mark, "time": NOW})
    with pytest.raises(ValueError):
        observer.mark_observation("BTCUSDT")


@pytest.mark.parametrize(
    "observed", [None, True, str(NOW), float(NOW), -1, 2**53, NOW - 5001, NOW + 5001]
)
def test_exchange_time_must_be_present_integer_and_fresh(observed):
    observer, _ = mark_provider(
        {"symbol": "BTCUSDT", "markPrice": "100", "time": observed}
    )
    with pytest.raises(ValueError):
        observer.mark_observation("BTCUSDT")


@pytest.mark.parametrize("observed", [NOW - 4750, NOW, NOW + 5000])
def test_skew_boundaries_use_both_request_start_and_completion(observed):
    observer, _ = mark_provider(
        {"symbol": "BTCUSDT", "markPrice": "100", "time": observed},
        ticks=(NOW, NOW + 250),
    )
    assert observer.mark_observation("BTCUSDT")["observed_at_ms"] == observed


@pytest.mark.parametrize("observed", [NOW - 5000, NOW + 5250])
def test_request_delay_cannot_extend_the_observation_freshness_window(observed):
    observer, _ = mark_provider(
        {"symbol": "BTCUSDT", "markPrice": "100", "time": observed},
        ticks=(NOW, NOW + 250),
    )
    with pytest.raises(ValueError, match="stale or future"):
        observer.mark_observation("BTCUSDT")


@pytest.mark.parametrize("ticks", [(NOW, NOW - 1), (NOW, NOW + 5001)])
def test_discontinuous_request_clock_fails_closed(ticks):
    observer, market = mark_provider(ticks=ticks)
    with pytest.raises(ValueError, match="observation clock"):
        observer.mark_observation("BTCUSDT")
    assert len(market.calls) == 1


@pytest.mark.parametrize("invalid", [None, True, str(NOW), float(NOW), -1, 2**53])
@pytest.mark.parametrize("index", [0, 1])
def test_both_local_clock_samples_must_be_integer_timestamps(invalid, index):
    ticks = [NOW, NOW]
    ticks[index] = invalid
    observer, market = mark_provider(ticks=ticks)
    with pytest.raises(ValueError):
        observer.mark_observation("BTCUSDT")
    assert len(market.calls) == index


@pytest.mark.parametrize("raw_symbol", [None, "", "btcusdt", "BTCUSDT ", "BTC/USDT"])
def test_invalid_requested_symbol_fails_before_request(raw_symbol):
    observer, market = mark_provider()
    with pytest.raises(ValueError):
        observer.mark_observation(raw_symbol)
    assert market.calls == []


@pytest.mark.parametrize("scope", ["provider", "transport"])
def test_mark_observation_rejects_non_testnet_binding(scope):
    observer, market = mark_provider()
    if scope == "provider":
        observer.environment = "LIVE"
    else:
        market.environment = "LIVE"
    with pytest.raises(ValueError, match="Testnet"):
        observer.mark_observation("BTCUSDT")
    assert market.calls == []


def test_transport_failure_is_not_retried_or_replaced_with_another_observation():
    observer, market = mark_provider()

    def unavailable(path, value):
        raise PublicMarketError("PUBLIC_TRANSPORT_FAILURE")

    market.mutate = unavailable
    with pytest.raises(PublicMarketError, match="PUBLIC_TRANSPORT_FAILURE"):
        observer.mark_observation("BTCUSDT")
    assert market.calls == [("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"})]


def test_lightweight_observation_preserves_full_call_result_and_requests():
    baseline_market = Market()
    baseline = provider(baseline_market)("BTCUSDT")
    market = Market()
    observer = provider(market)
    observer.mark_observation("BTCUSDT")
    assert market.calls == [("/fapi/v1/premiumIndex", {"symbol": "BTCUSDT"})]
    market.calls.clear()
    assert observer("BTCUSDT") == baseline
    assert market.calls == baseline_market.calls
    assert len(market.calls) == 4
