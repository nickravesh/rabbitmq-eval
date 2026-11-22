"""Tier 1 E2E tests for Features 1 & 2: Clock Probe & Host Doctor."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import pytest
from typer.testing import CliRunner

from rmqbench.cli import app
from rmqbench.tools.clock_probe import compare_readings, read_clock

pytestmark = pytest.mark.e2e


def test_read_clock_keys_and_monotonicity() -> None:
    """Feature 1: read_clock() returns required monotonic keys and positive values."""
    reading = read_clock()
    required_keys = {"monotonic_ns", "uptime_s", "monotonic_s", "diff_s", "diff_valid"}
    assert required_keys.issubset(reading.keys()), f"Missing keys in clock reading: {reading}"
    assert isinstance(reading["monotonic_ns"], int)
    assert reading["monotonic_ns"] > 0
    assert reading["uptime_s"] > 0.0
    assert reading["monotonic_s"] > 0.0
    assert isinstance(reading["diff_valid"], bool)


def test_read_clock_subsequent_readings_increase() -> None:
    """Feature 1: Monotonic nanosecond clock strictly non-decreasing across subsequent calls."""
    r1 = read_clock()
    r2 = read_clock()
    assert r2["monotonic_ns"] >= r1["monotonic_ns"]
    assert r2["monotonic_s"] >= r1["monotonic_s"]


def test_compare_readings_success() -> None:
    """Feature 1: compare_readings returns success for valid sequential readings."""
    r1 = {
        "monotonic_ns": 1_000_000_000_000,
        "uptime_s": 1000.0,
        "monotonic_s": 1000.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    r2 = {
        "monotonic_ns": 1_000_050_000_000,  # +50ms
        "uptime_s": 1000.05,
        "monotonic_s": 1000.05,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    success, errors = compare_readings(r1, r2)
    assert success is True
    assert errors == []


def test_compare_readings_clock_regression() -> None:
    """Feature 1: compare_readings flags clock regression as critical error."""
    r1 = {
        "monotonic_ns": 2_000_000_000,
        "uptime_s": 2.0,
        "monotonic_s": 2.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    r2 = {
        "monotonic_ns": 1_000_000_000,  # Regressed!
        "uptime_s": 1.0,
        "monotonic_s": 1.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    success, errors = compare_readings(r1, r2)
    assert success is False
    assert any("not greater than" in e for e in errors)


def test_compare_readings_gap_exceeds_60s() -> None:
    """Feature 1: compare_readings fails if inter-container gap exceeds 60s."""
    r1 = {
        "monotonic_ns": 1_000_000_000_000,
        "uptime_s": 1000.0,
        "monotonic_s": 1000.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    r2 = {
        "monotonic_ns": 1_065_000_000_000,  # +65s gap
        "uptime_s": 1065.0,
        "monotonic_s": 1065.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    success, errors = compare_readings(r1, r2)
    assert success is False
    assert any("exceeds 60s" in e for e in errors)


def test_compare_readings_invalid_diff_first() -> None:
    """Feature 1: compare_readings fails if first container has excessive mono-uptime drift."""
    r1 = {
        "monotonic_ns": 1_000_000_000_000,
        "uptime_s": 1005.0,
        "monotonic_s": 1000.0,
        "diff_s": 5.0,  # >= 2.0s
        "diff_valid": False,
    }
    r2 = {
        "monotonic_ns": 1_000_010_000_000,
        "uptime_s": 1005.01,
        "monotonic_s": 1000.01,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    success, errors = compare_readings(r1, r2)
    assert success is False
    assert any("diff |mono - uptime| >= 2.0s" in e for e in errors)


def test_compare_readings_invalid_diff_second() -> None:
    """Feature 1: compare_readings fails if second container has excessive drift."""
    r1 = {
        "monotonic_ns": 1_000_000_000_000,
        "uptime_s": 1000.0,
        "monotonic_s": 1000.0,
        "diff_s": 0.01,
        "diff_valid": True,
    }
    r2 = {
        "monotonic_ns": 1_000_010_000_000,
        "uptime_s": 1004.0,
        "monotonic_s": 1000.01,
        "diff_s": 3.99,
        "diff_valid": False,
    }
    success, errors = compare_readings(r1, r2)
    assert success is False
    assert any("Container 2 diff" in e for e in errors)


def test_doctor_host_script_exists_and_readable() -> None:
    """Feature 2: scripts/doctor_host.sh exists and is readable."""
    script_path = Path("scripts/doctor_host.sh")
    assert script_path.exists(), f"Doctor script missing at {script_path}"
    assert os.access(script_path, os.R_OK)
    content = script_path.read_text(encoding="utf-8")
    assert "docker" in content.lower()


def test_check_clock_script_exists_and_readable() -> None:
    """Feature 1: scripts/check_clock.sh exists and is readable."""
    script_path = Path("scripts/check_clock.sh")
    assert script_path.exists(), f"Check clock script missing at {script_path}"
    assert os.access(script_path, os.R_OK)
    content = script_path.read_text(encoding="utf-8")
    assert "clock_probe" in content


def test_cli_doctor_command() -> None:
    """Feature 2: rmqbench doctor CLI invocation executes successfully."""
    runner = CliRunner()
    result = runner.invoke(app, ["doctor"])
    assert result.exit_code == 0
    assert "doctor" in result.stdout.lower()


def test_cli_validate_spec_command_help() -> None:
    """Feature 2: rmqbench validate-spec command exposes help."""
    runner = CliRunner()
    result = runner.invoke(app, ["validate-spec", "--help"])
    assert result.exit_code == 0
    assert "validate" in result.stdout.lower()


def test_cli_plan_command_help() -> None:
    """Feature 2: rmqbench plan command exposes help."""
    runner = CliRunner()
    result = runner.invoke(app, ["plan", "--help"])
    assert result.exit_code == 0
    assert "plan" in result.stdout.lower()


def test_frozen_resource_preset_boundary_calculation() -> None:
    """Feature 2: Frozen resource preset enforces §3.4 constraints."""
    from rmqbench.env import RuntimeEnv

    env = RuntimeEnv()
    # Check that broker_cpus, bench_cpus, and broker_mem are within §3.4 ranges
    assert 1.0 <= env.broker_cpus <= 4.0
    assert 1.0 <= env.bench_cpus <= 8.0
    assert "g" in env.broker_mem.lower() or "m" in env.broker_mem.lower()


def test_clock_probe_module_execution() -> None:
    """Feature 1: Invoking clock_probe via Python subprocess produces valid JSON."""
    proc = subprocess.run(
        [sys.executable, "-m", "rmqbench.tools.clock_probe"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    data = json.loads(proc.stdout)
    assert "monotonic_ns" in data
    assert data["monotonic_ns"] > 0


def test_clock_probe_compare_json_cli_flow() -> None:
    """Feature 1: Clock probe --compare-json correctly evaluates CLI input."""
    r1 = read_clock()
    proc = subprocess.run(
        [sys.executable, "-m", "rmqbench.tools.clock_probe", "--compare-json", json.dumps(r1)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    assert "PASS" in proc.stdout
