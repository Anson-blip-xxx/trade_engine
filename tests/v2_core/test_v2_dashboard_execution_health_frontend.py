"""Isolated browser-state checks; no database or external service is used."""

import shutil
import subprocess
from pathlib import Path

import pytest


def test_execution_health_races_freshness_failure_priority_and_scope():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node required for isolated frontend tests")
    root = Path(__file__).resolve().parents[2]
    subprocess.run(
        [
            node,
            str(root / "tests/v2_core/dashboard_execution_health_frontend.cjs"),
            str(root / "web/v2_dashboard/app.js"),
        ],
        check=True,
        timeout=10,
    )
