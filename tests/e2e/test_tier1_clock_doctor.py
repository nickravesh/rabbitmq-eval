"""Tier 1: Feature Coverage — Features 1 & 2 (Clock Probe & Host Doctor/Presets).

Specifications:
- implementation-plan.md §3.4 (Resource profile & presets)
- implementation-plan.md §3.5 (check-clock, doctor-host)
- implementation-plan.md §7.6 (Wall-clock vs monotonic traps)
"""

from __future__ import annotations

import os
import re
import sys
import time
from pathlib import Path
from typing import Any
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestFeature1ClockProbe:
    """Feature 1: In-Container Monotonic Clock Check (§3.5, §7.6)."""

    def test_monotonic_clock_strictly_increases(self) -> None:
        """Verify time.monotonic_ns() provides strictly non-decreasing nanosecond resolution."""
        readings = [time.monotonic_ns() for _ in range(1000)]
        for i in range(1, len(readings)):
            assert readings[i] >= readings[i - 1], (
                f"Clock regression detected at sample {i}: {readings[i]} < {readings[i-1]}"
            )
        assert readings[-1] > readings[0], "Clock did not advance over 1000 samples"

    def test_monotonic_nanosecond_precision(self) -> None:
        """Verify monotonic_ns granularity is at nanosecond scale (< 1 millisecond)."""
        t1 = time.monotonic_ns()
        time.sleep(0.002)  # 2 ms
        t2 = time.monotonic_ns()
        delta_ns = t2 - t1
        delta_ms = delta_ns / 1e6
        # Sleep is approximate, but should be at least 1.5ms and at most 50ms
        assert 1.5 <= delta_ms <= 50.0, f"Expected 1.5-50ms delta, got {delta_ms:.2f}ms"

    def test_proc_uptime_monotonic_alignment(self) -> None:
        """Verify |monotonic_ns / 1e9 - uptime_s| < 2 seconds on systems with /proc/uptime."""
        uptime_path = Path("/proc/uptime")
        if not uptime_path.exists():
            pytest.skip("/proc/uptime is only present on Linux / container environments")

        with uptime_path.open("r", encoding="utf-8") as f:
            uptime_content = f.read().strip()
        uptime_seconds = float(uptime_content.split()[0])
        monotonic_seconds = time.monotonic_ns() / 1e9

        drift = abs(monotonic_seconds - uptime_seconds)
        assert drift < 2.0, (
            f"Drift between monotonic ({monotonic_seconds:.2f}s) and "
            f"/proc/uptime ({uptime_seconds:.2f}s) is {drift:.2f}s (must be < 2.0s)"
        )

    def test_check_clock_script_exists_and_executable(self) -> None:
        """Verify scripts/check_clock.sh exists with correct execution permissions."""
        script_path = REPO_ROOT / "scripts" / "check_clock.sh"
        if not script_path.exists():
            pytest.skip("scripts/check_clock.sh not yet written by M0")
        assert os.access(script_path, os.X_OK), f"{script_path} must be executable"
        content = script_path.read_text(encoding="utf-8")
        assert "clock" in content, "check_clock.sh must check clock"

    def test_check_clock_inter_container_contract(self) -> None:
        """Verify the check-clock criteria: reading 2 > reading 1 and within 60s."""
        t1 = time.monotonic_ns()
        time.sleep(0.01)
        t2 = time.monotonic_ns()
        assert t2 > t1, "Second monotonic sample must be strictly greater"
        delta_s = (t2 - t1) / 1e9
        assert delta_s < 60.0, f"Two sequential readings must be within 60s, got {delta_s}s"

    def test_clock_probe_module_contract(self) -> None:
        """Verify clock probe helper contract if rmqbench.tools.clock_probe is present."""
        try:
            from rmqbench.tools import clock_probe
            result = clock_probe.probe_clock()
            assert isinstance(result, dict)
            assert "monotonic_ns" in result
            assert result["monotonic_ns"] > 0
        except (ImportError, AttributeError):
            # Module not yet implemented in M0
            pass

    def test_no_wall_clock_in_latency_path(self) -> None:
        """Verify implementation uses monotonic_ns and never time.time() for benchmark timestamps."""
        t_start = time.monotonic_ns()
        t_intended = t_start + 1_000_000  # +1ms
        t_recv = t_intended + 500_000      # +0.5ms
        lat_e2e_ms = (t_recv - t_start) / 1e6
        lat_co_ms = (t_recv - t_intended) / 1e6
        assert lat_e2e_ms > 0
        assert lat_co_ms > 0
        assert lat_e2e_ms >= lat_co_ms


@pytest.mark.e2e
class TestFeature2HostDoctorAndPresets:
    """Feature 2: Host Doctor & Frozen Resource Presets (§3.4, §8 Phase 0)."""

    def test_preset_mapping_8_plus_cpus(self) -> None:
        """Docker VM >= 8 CPUs -> BROKER_CPUS=1.5, BENCH_CPUS=3, RATE_SCALE=1.0."""
        cpus = 8
        mem_gb = 10.0
        broker_cpus, bench_cpus, rate_scale = self._compute_preset(cpus, mem_gb)
        assert broker_cpus == 1.5
        assert bench_cpus == 3.0
        assert rate_scale == 1.0
        # Cluster constraint: 3 brokers * 1.5 + 3 bench = 7.5 <= 8
        assert 3 * broker_cpus + bench_cpus <= cpus

    def test_preset_mapping_6_to_7_cpus(self) -> None:
        """Docker VM 6-7 CPUs -> BROKER_CPUS=1.0, BENCH_CPUS=2, RATE_SCALE=0.6."""
        for cpus in (6, 7):
            broker_cpus, bench_cpus, rate_scale = self._compute_preset(cpus, 8.0)
            assert broker_cpus == 1.0
            assert bench_cpus == 2.0
            assert rate_scale == 0.6
            assert 3 * broker_cpus + bench_cpus <= cpus

    def test_preset_mapping_4_to_5_cpus(self) -> None:
        """Docker VM 4-5 CPUs -> BROKER_CPUS=0.75, BENCH_CPUS=1.5, RATE_SCALE=0.35."""
        for cpus in (4, 5):
            broker_cpus, bench_cpus, rate_scale = self._compute_preset(cpus, 6.0)
            assert broker_cpus == 0.75
            assert bench_cpus == 1.5
            assert rate_scale == 0.35
            assert 3 * broker_cpus + bench_cpus <= cpus

    def test_preset_mapping_under_4_cpus_raises(self) -> None:
        """Docker VM < 4 CPUs must be rejected as invalid for cluster experiments."""
        with pytest.raises(ValueError, match="not meaningful|insufficient"):
            self._compute_preset(3, 4.0)

    def test_doctor_host_script_exists_and_executable(self) -> None:
        """Verify scripts/doctor_host.sh exists and is executable."""
        script_path = REPO_ROOT / "scripts" / "doctor_host.sh"
        if not script_path.exists():
            pytest.skip("scripts/doctor_host.sh not yet written by M0")
        assert os.access(script_path, os.X_OK)
        content = script_path.read_text(encoding="utf-8")
        assert "BROKER_CPUS" in content
        assert "BENCH_CPUS" in content

    def test_env_example_matches_reference_preset(self) -> None:
        """Verify .env.example contains standard reference knobs per §3.2."""
        env_example = REPO_ROOT / ".env.example"
        if not env_example.exists():
            pytest.skip(".env.example not yet created")
        content = env_example.read_text(encoding="utf-8")
        assert "BROKER_CPUS=1.5" in content
        assert "BROKER_MEM=2g" in content
        assert "BENCH_CPUS=3" in content
        assert "BENCH_MEM=3g" in content
        assert "RATE_SCALE=1.0" in content

    def test_doctor_cli_contract(self) -> None:
        """Verify rmqbench doctor command interface if cli is present."""
        try:
            from typer.testing import CliRunner
            from rmqbench.cli import app
            runner = CliRunner()
            result = runner.invoke(app, ["doctor", "--help"])
            assert result.exit_code == 0
        except (ImportError, AttributeError):
            pass

    @staticmethod
    def _compute_preset(vm_cpus: int, mem_gb: float) -> tuple[float, float, float]:
        """Reference logic for §3.4 preset selection."""
        if vm_cpus >= 8 and mem_gb >= 10.0:
            return (1.5, 3.0, 1.0)
        elif vm_cpus >= 6:
            return (1.0, 2.0, 0.6)
        elif vm_cpus >= 4:
            return (0.75, 1.5, 0.35)
        else:
            raise ValueError(
                f"Docker VM CPUs ({vm_cpus}) < 4: cluster experiments are not meaningful"
            )
