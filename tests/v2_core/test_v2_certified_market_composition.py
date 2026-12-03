"""Optional cache acceleration is not a new account or execution authority."""

import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from test_v2_strategy_runtime_job import configuration
from test_v2_strategy_runtime_job import job_case as job_fixture

from services import v2_managed_testnet as managed
from services import v2_strategy_runtime_job as runtime
from v2_core.scheduling import CLAIM_COUNT_FIELDS

job_case = job_fixture


def configured(monkeypatch, settings):
    binding = configuration().entry.binding
    monkeypatch.setattr(managed, "scope_for", lambda *_: binding.scope)
    return runtime.typed_entry_ports_for(
        binding.tenant_id,
        {
            "target_registry": binding.registry_id,
            "binding_version": binding.binding_version,
            "epoch": binding.epoch,
            "worker_token": binding.worker_token,
        },
        settings,
    ).job_args[0]


@pytest.mark.parametrize("value,enabled", [("true", True), ("false", False)])
def test_cache_is_explicit_and_cannot_enable_entries(monkeypatch, value, enabled):
    config = configured(monkeypatch, {"V2_TYPED_CERTIFIED_MARKET_CACHE": value})
    assert config.certified_market_cache is enabled
    assert config.entries_enabled is False
    assert configured(monkeypatch, {}).certified_market_cache is False


@pytest.mark.parametrize("value", [True, 1, None, [], "1", "TRUE", " true"])
def test_cache_mode_rejects_ambiguous_values(monkeypatch, value):
    with pytest.raises(ValueError, match="EXPLICIT_TESTNET_MODE_REQUIRED"):
        configured(monkeypatch, {"V2_TYPED_CERTIFIED_MARKET_CACHE": value})


@pytest.mark.parametrize("value", [0, 1, "true", None])
def test_job_cache_flag_requires_a_boolean(value):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(configuration(), certified_market_cache=value)


def test_cache_transport_is_local_bounded_and_exposes_no_write(monkeypatch):
    import redis

    settings, calls = {}, []

    def factory(**kwargs):
        settings.update(kwargs)
        return SimpleNamespace(
            hmget=lambda *args: calls.append(args) or [b"1", b"hash", b"payload"],
            close=lambda: calls.append("CLOSE"),
        )

    monkeypatch.setattr(redis, "Redis", factory)
    port = runtime._CertifiedCachePort()
    key, fields = "v2:incremental:SANDBOX:BTCUSDT", ("version", "digest", "payload")
    assert port.hmget(key, fields) == [b"1", b"hash", b"payload"]
    assert calls == [(key, fields)]
    retry = settings.pop("retry")
    assert retry._retries == 0
    assert settings == {
        "unix_socket_path": "/var/lib/trade-engine-v2/redis.sock",
        "socket_connect_timeout": 0.2,
        "socket_timeout": 0.2,
        "retry_on_timeout": False,
    }
    for invalid_key, invalid_fields in (
        ("v2:incremental:LIVE:BTCUSDT", fields),
        ("v2:accounts:secrets", fields),
        (key, ("payload",)),
    ):
        with pytest.raises(ValueError, match="CANDLE_CACHE_READ_SCOPE"):
            port.hmget(invalid_key, invalid_fields)
    assert not any(hasattr(port, name) for name in ("set", "eval", "delete", "hset"))
    port.close()
    assert calls[-1] == "CLOSE"


def test_claim_summary_only_emits_bounded_plain_count_fields(capsys):
    counts = dict.fromkeys(CLAIM_COUNT_FIELDS, 1)
    counts.update(total=1001, freshness_unknown=True, secret="not-for-logs")
    runtime._batch_diagnostic(
        {"status": "COMPLETED", "signals": {}, "diagnostics": {"claim_counts": counts}},
        "s3",
    )
    output = capsys.readouterr().out
    report = json.loads(output)
    assert "not-for-logs" not in output
    assert "total" not in report["claim_counts"]
    assert "freshness_unknown" not in report["claim_counts"]
    assert set(report["claim_counts"]) == set(CLAIM_COUNT_FIELDS) - {
        "total", "freshness_unknown"
    }


@pytest.mark.parametrize("source", ["quant", "tv_bridge", "s3"])
@pytest.mark.parametrize("cleanup_error", [False, True])
def test_enabled_composition_shares_one_wrapper_and_closes_auxiliary_port(
    job_case, monkeypatch, capsys, source, cleanup_error
):
    from services import v2_strategy_certified_market_reader as certified
    from v2_core import market_candle_certificates as certificates

    original = job_case.reader
    job_case.config = replace(job_case.config, certified_market_cache=True)

    def close():
        job_case.db.events.append("CACHE_CLOSE")
        if cleanup_error:
            raise OSError("cleanup unavailable")

    cache = SimpleNamespace(close=close)
    read_head = lambda _symbol: None
    monkeypatch.setattr(runtime, "_CertifiedCachePort", lambda: cache)
    monkeypatch.setattr(
        certificates, "CandleCertificates",
        lambda connect, environment: SimpleNamespace(read_head=read_head),
    )

    def wrapper(fallback, **kwargs):
        assert fallback is original
        assert kwargs["read_head"] is read_head and kwargs["cache"] is cache
        job_case.reader = SimpleNamespace(
            counters={"certified_hits": 3, "certified_fallbacks": 1}
        )
        return job_case.reader

    monkeypatch.setattr(certified, "CertifiedMarketReader", wrapper)
    assert runtime.typed_runtime_job(
        job_case.stop, job_case.config, source
    ) == "COMPLETED"
    assert "DISPATCH" in job_case.db.events
    assert job_case.db.events[-2:] == ["CACHE_CLOSE", "CLIENT_CLOSE"]
    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    # Metrics are bounded by the same job diagnostic serializer as timings.
    assert any("certified_hits" in json.dumps(item) for item in reports)


@pytest.mark.parametrize("stage", ["certificate", "cache", "wrapper", "counters"])
def test_optional_setup_and_diagnostic_failure_never_skip_dispatch(
    job_case, monkeypatch, stage
):
    from services import v2_strategy_certified_market_reader as certified
    from v2_core import market_candle_certificates as certificates

    job_case.config = replace(job_case.config, certified_market_cache=True)
    cache = SimpleNamespace(close=lambda: job_case.db.events.append("CACHE_CLOSE"))
    monkeypatch.setattr(runtime, "_CertifiedCachePort", lambda: cache)
    monkeypatch.setattr(certificates, "CandleCertificates",
                        lambda *_: SimpleNamespace(read_head=lambda _: None))

    def failure(*_args, **_kwargs):
        raise RuntimeError("optional acceleration unavailable")

    if stage == "certificate":
        monkeypatch.setattr(certificates, "CandleCertificates", failure)
    elif stage == "cache":
        monkeypatch.setattr(runtime, "_CertifiedCachePort", failure)
    elif stage == "wrapper":
        monkeypatch.setattr(certified, "CertifiedMarketReader", failure)
    else:
        class BrokenCounters:
            @property
            def counters(self):
                raise ValueError("diagnostic unavailable")

        def wrapper(*_args, **_kwargs):
            job_case.reader = BrokenCounters()
            return job_case.reader

        monkeypatch.setattr(certified, "CertifiedMarketReader", wrapper)
    assert runtime.typed_runtime_job(job_case.stop, job_case.config, "s3") == "COMPLETED"
    assert "DISPATCH" in job_case.db.events
    assert job_case.db.events[-1] == "CLIENT_CLOSE"
    assert ("CACHE_CLOSE" in job_case.db.events) is (stage in {"wrapper", "counters"})
