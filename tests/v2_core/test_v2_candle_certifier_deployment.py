"""Static deployment contract; never starts a service or writes a certificate."""

import shlex
from configparser import ConfigParser
from pathlib import Path

DEPLOY = Path(__file__).resolve().parents[2] / "deploy/v2-testnet"


def unit(name):
    result = ConfigParser(interpolation=None)
    assert result.read(DEPLOY / name)
    return result


def test_certifier_runs_only_bounded_archive_proof_maintenance():
    config = unit("trade-v2-candle-certifier.service")
    service = config["Service"]
    command = shlex.split(service["ExecStart"])
    assert command == [
        "/opt/trade-engine-v2/venvs/managed-controller-20260927/bin/python",
        "-m", "scripts.v2_certify_market_cache", "--limit", "16",
        "--budget-ms", "3000", "--write-certificates", "--uncertified-only",
        "--resume-progress",
    ]
    assert service["WorkingDirectory"] == "/opt/trade-engine-v2/market-hub"
    assert service["User"] == service["Group"] == "ubuntu"
    assert service["Type"] == "oneshot" and service["Restart"] == "no"
    assert config["Unit"]["StartLimitIntervalSec"] == "0"
    assert set(config["Unit"]["Requires"].split()) == {
        "postgresql@16-tradev2.service", "trade-v2-cache.service",
        "trade-v2-clickhouse.service",
    }
    assert config["Unit"]["After"] == config["Unit"]["Requires"]
    assert "Install" not in config  # Enabled only through its bounded timer.
    assert all("execution" not in value for value in config["Unit"].values())
    assert all("entry-disabled" not in value for value in service.values())


def test_optional_certifier_has_hard_deadline_and_low_resource_priority():
    service = unit("trade-v2-candle-certifier.service")["Service"]
    # Kill immediately at the start deadline; no extra termination grace period.
    assert service["TimeoutStartSec"] == "12"
    assert service["TimeoutStartFailureMode"] == "kill"
    assert service["TimeoutStopSec"] == "1"
    assert service["KillMode"] == "control-group"
    assert service["CPUQuota"] == "50%" and service["MemoryMax"] == "256M"
    assert service["Nice"] == "10" and service["IOSchedulingClass"] == "idle"
    assert service["TasksMax"] == "16"


def test_certifier_has_no_order_secrets_or_external_network_authority():
    service = unit("trade-v2-candle-certifier.service")["Service"]
    assert set(shlex.split(service["Environment"])) == {
        "PYTHONDONTWRITEBYTECODE=1", "PYTHONUNBUFFERED=1",
        "OPENBLAS_NUM_THREADS=1", "OMP_NUM_THREADS=1", "MKL_NUM_THREADS=1",
    }
    for key in (
        "EnvironmentFile", "LoadCredential", "LoadCredentialEncrypted",
        "SetCredential", "PassEnvironment", "ReadWritePaths", "ExecStartPre",
        "ExecStartPost",
    ):
        assert key not in service
    assert set(service["InaccessiblePaths"].split()) == {
        "-/etc/trade-engine-v2", "-/run/credentials",
    }
    assert service["ProtectSystem"] == "strict" and service["ProtectHome"] == "yes"
    for key in ("NoNewPrivileges", "PrivateTmp", "PrivateDevices"):
        assert service[key] == "yes"
    assert service["CapabilityBoundingSet"] == service["AmbientCapabilities"] == ""
    assert service["IPAddressDeny"] == "any"
    assert service["IPAddressAllow"] == "localhost"
    assert service["RestrictAddressFamilies"] == "AF_UNIX AF_INET"
    assert service["UMask"] == "0077" and service["LimitCORE"] == "0"


def test_timer_waits_for_completion_and_never_accumulates_missed_runs():
    config = unit("trade-v2-candle-certifier.timer")
    timer = config["Timer"]
    assert timer["OnBootSec"] == "30"
    assert timer["OnUnitInactiveSec"] == "15"
    assert timer["AccuracySec"] == "1"
    assert timer["Persistent"] == "false"
    assert timer["Unit"] == "trade-v2-candle-certifier.service"
    assert "OnUnitActiveSec" not in timer and "OnCalendar" not in timer
    assert config["Install"]["WantedBy"] == "timers.target"
