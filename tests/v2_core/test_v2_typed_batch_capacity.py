"""Pure runtime count/time configuration tests; no credentials or network."""

from dataclasses import replace
from uuid import uuid4

import pytest
from test_v2_strategy_runtime_job import configuration, forbidden

from services import v2_managed_testnet as managed
from services import v2_strategy_runtime_job as runtime


def ports(monkeypatch, values):
    binding = configuration().entry.binding
    target = {
        "target_registry": binding.registry_id,
        "binding_version": binding.binding_version,
        "epoch": binding.epoch,
        "worker_token": binding.worker_token,
    }
    monkeypatch.setattr(managed, "scope_for", lambda *_: binding.scope)
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(runtime, "_market_client", forbidden)
    return runtime.typed_entry_ports_for(binding.tenant_id, target, values)


@pytest.mark.parametrize("enabled", ["false", "true"])
def test_capacity_defaults_do_not_grant_entry_authority(monkeypatch, enabled):
    result = ports(monkeypatch, {"V2_CONTROLLER_ENABLE_ENTRIES": enabled})
    config = result.job_args[0]
    assert config.entry.limit == 40
    assert config.entry.budget_ms == 20000
    assert config.entries_enabled is (enabled == "true")
    assert config.selected_leverage == 2
    assert result.sources == ("quant", "tv_bridge", "s3")


@pytest.mark.parametrize("limit,budget", [(1, 100), (40, 20000), (100, 60000)])
def test_batch_capacity_is_explicit_and_bounded(monkeypatch, limit, budget):
    result = ports(
        monkeypatch,
        {
            "V2_TYPED_ENTRY_BATCH_LIMIT": str(limit),
            "V2_TYPED_ENTRY_BATCH_BUDGET_MS": str(budget),
        },
    )
    assert result.job_args[0].entry.limit == limit
    assert result.job_args[0].entry.budget_ms == budget


@pytest.mark.parametrize(
    "values",
    [
        {"V2_TYPED_ENTRY_BATCH_LIMIT": "0"},
        {"V2_TYPED_ENTRY_BATCH_LIMIT": "101"},
        {"V2_TYPED_ENTRY_BATCH_LIMIT": "４０"},
        {"V2_TYPED_ENTRY_BATCH_LIMIT": "-1"},
        {"V2_TYPED_ENTRY_BATCH_LIMIT": True},
        {"V2_TYPED_ENTRY_BATCH_LIMIT": 40},
        {"V2_TYPED_ENTRY_BATCH_BUDGET_MS": "99"},
        {"V2_TYPED_ENTRY_BATCH_BUDGET_MS": "60001"},
        {"V2_TYPED_ENTRY_BATCH_BUDGET_MS": "2e4"},
        {"V2_ENTRY_WORK_MS": "59999"},
        {"V2_ENTRY_WORK_MS": "300001"},
        {"V2_ENTRY_WORK_MS": "60000", "V2_TYPED_ENTRY_BATCH_BUDGET_MS": "55001"},
    ],
)
def test_invalid_capacity_fails_before_account_or_venue_lookup(monkeypatch, values):
    monkeypatch.setattr(managed, "scope_for", forbidden)
    with pytest.raises(ValueError, match="TYPED_ENTRY_BATCH_CONFIG_INVALID"):
        runtime.typed_entry_ports_for(str(uuid4()), {}, values)


def test_process_budget_retains_time_for_maintenance_and_dispatch(monkeypatch):
    result = ports(
        monkeypatch,
        {"V2_ENTRY_WORK_MS": "60000", "V2_TYPED_ENTRY_BATCH_BUDGET_MS": "55000"},
    )
    assert result.job_args[0].entry.budget_ms == 55000


@pytest.mark.parametrize("limit", [0, 101, True, 1.0])
def test_entry_job_hard_count_bound(limit):
    with pytest.raises(ValueError, match="STRATEGY_ENTRY_JOB_BOUNDS_REQUIRED"):
        replace(configuration().entry, limit=limit)


@pytest.mark.parametrize("cadence", [0, 3, 5, 20])
def test_quant_market_retry_share_is_explicit_and_bounded(monkeypatch, cadence):
    result = ports(monkeypatch, {"V2_TYPED_QUANT_RETRY_EVERY": str(cadence)})
    assert result.job_args[0].quant_retry_every == cadence
    assert result.job_args[0].entries_enabled is False


@pytest.mark.parametrize("cadence", ["1", "2", "21", "-1", "５", True, 5])
def test_invalid_quant_market_retry_share(monkeypatch, cadence):
    with pytest.raises(ValueError):
        ports(monkeypatch, {"V2_TYPED_QUANT_RETRY_EVERY": cadence})
