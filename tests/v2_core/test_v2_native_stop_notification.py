"""Native-stop failure notices are bounded DM evidence, never close receipts."""

import json
from decimal import localcontext

import pytest
from test_v2_account_inventory import TelegramConnection

from v2_core.runtime_policy import resolve
from v2_core.telegram import TelegramDeliveryError, TelegramOperationalSink


def notice(**changes):
    return {
        "account_id": "qa-account",
        "status": "NATIVE_STOP_STALLED",
        "symbol": "HOMEUSDT",
        "mark_price": "0.0033468",
        "stop_price": "0.003282",
        "first_observed_ms": 1796688000000,
        "observed_at_ms": 1796688030000,
        "fallback_enabled": True,
        **changes,
    }


def notify():
    connection = TelegramConnection()
    connection.raw = b'{"ok":true,"result":{"message_id":1,"chat":{"id":123}}}'
    return connection, TelegramOperationalSink(
        token="12345:abcdefghijklmnop",
        chat_id="-123",
        alerts_chat_id="123",
        environment="SANDBOX",
        connection_factory=lambda *args, **kwargs: connection,
    )


@pytest.mark.parametrize("enabled", [True, False])
def test_native_stop_uses_dm_and_never_claims_close(enabled):
    connection, sink = notify()
    with localcontext() as context:
        context.prec = 3
        assert sink(
            "qa-event",
            "SANDBOX",
            "PROTECTION_RECOVERY",
            notice(
                fallback_enabled=enabled,
                secret="never-forward",
                raw="private-response",
            ),
        )
    body = json.loads(connection.calls[0][1]["body"])
    assert str(body["chat_id"]) == "123"
    assert "0.0033468" in body["text"] and "0.003282" in body["text"]
    assert "30 秒" in body["text"] and "UTC+8" in body["text"]
    assert "本通知不代表已平仓" in body["text"]
    assert ("通过后尝试只减仓" if enabled else "自动减仓未启用") in body["text"]
    assert (
        "never-forward" not in body["text"] and "private-response" not in body["text"]
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"symbol": "<script>"},
        {"account_id": "account\nspoof"},
        {"fallback_enabled": 1},
        {"first_observed_ms": True},
        {"observed_at_ms": 0},
        {"mark_price": "NaN"},
        {"stop_price": "-1"},
        {"mark_price": "1e-19"},
        {"stop_price": None},
    ],
)
def test_invalid_notice_never_calls_telegram(changes):
    connection, sink = notify()
    with pytest.raises(TelegramDeliveryError, match="INVALID_PROTECTION_NOTIFICATION"):
        sink("qa-event", "SANDBOX", "PROTECTION_RECOVERY", notice(**changes))
    assert not connection.calls


@pytest.mark.parametrize(
    "key",
    [
        "protection.native_stop_grace_ms",
        "protection.native_stop_max_observation_gap_ms",
        "protection.native_stop_alert_interval_ms",
    ],
)
@pytest.mark.parametrize("value", [0, -1, True, "30000", 3600001])
def test_native_stop_policy_has_explicit_bounds(key, value):
    with pytest.raises(ValueError):
        resolve({key: value})


def test_native_stop_policy_defaults_are_bounded_and_do_not_change_entry_ttl():
    policy = resolve()
    assert policy["protection.native_stop_grace_ms"] == 30000
    assert policy["protection.native_stop_max_observation_gap_ms"] == 60000
    assert policy["protection.native_stop_alert_interval_ms"] == 300000
    assert policy["entry.decision_lifetime_ms"] == 30000
