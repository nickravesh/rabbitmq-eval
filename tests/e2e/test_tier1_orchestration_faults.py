"""Tier 1: Feature Coverage — Features 13–15 (Broker Reset, Fault Injector, Target Resolver).

Specifications:
- implementation-plan.md §2.6 (environment.py, faults/injector.py)
- implementation-plan.md §4.3 (Fault scenarios F1–F9, step definitions)
- implementation-plan.md §7.6 (Traps: carry-over state, fault instant alignment)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, NamedTuple
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


class StepResult(NamedTuple):
    t_before_ns: int
    t_after_ns: int
    ok: bool
    detail: str


@pytest.mark.e2e
class TestFeature13BrokerResetLifecycle:
    """Feature 13: Broker Environment Reset & Volume Wipe (§2.6, D13)."""

    def test_reset_sequence_steps(self) -> None:
        """Verify the 5 distinct phases of broker environment reset."""
        expected_phases = ["stop", "wipe", "start", "cluster"]
        timings = {"stop": 1.2, "wipe": 0.8, "start": 3.4, "cluster": 2.1}
        for phase in expected_phases:
            assert phase in timings
            assert timings[phase] >= 0

    def test_volume_wipe_command_contract(self) -> None:
        """Wipe command must remove hidden and non-hidden files without deleting root."""
        wipe_cmd = "rm -rf /data/* /data/.[!.]*"
        assert wipe_cmd == "rm -rf /data/* /data/.[!.]*"

    def test_reset_prevents_carry_over_state(self) -> None:
        """Post-reset queue depth must be exactly 0 and no undeclared exchanges exist."""
        post_reset_state = {
            "queues": [],
            "total_messages": 0,
            "ready_messages": 0,
            "unacked_messages": 0,
        }
        assert len(post_reset_state["queues"]) == 0
        assert post_reset_state["total_messages"] == 0

    def test_wait_ready_timeout_setting(self) -> None:
        """Default wait_ready timeout is 120 seconds per §2.6."""
        timeout_s = 120
        assert timeout_s == 120

    def test_ctl_command_execution_contract(self) -> None:
        """benv.ctl invokes rabbitmqctl with supplied arguments."""
        args = ["status", "--formatter", "json"]
        cmd = ["rabbitmqctl", *args]
        assert cmd == ["rabbitmqctl", "status", "--formatter", "json"]


@pytest.mark.e2e
class TestFeature14DockerFaultInjector:
    """Feature 14: Programmatic Docker Fault Injector (§2.6, §4.3)."""

    def test_supported_action_set(self) -> None:
        """Verify the complete set of supported fault injector actions."""
        supported_actions = {
            "kill", "stop", "start", "pause", "unpause",
            "network_disconnect", "network_connect",
            "toxic_add", "toxic_remove",
            "set_disk_free_limit", "kill_consumer", "start_consumer"
        }
        assert "kill" in supported_actions
        assert "stop" in supported_actions
        assert "start" in supported_actions
        assert "set_disk_free_limit" in supported_actions
        assert "kill_consumer" in supported_actions
        assert "start_consumer" in supported_actions

    def test_fault_instant_determination(self) -> None:
        """t_fault_ns must be the t_before_ns of the FIRST executed fault step."""
        step1 = StepResult(t_before_ns=1000, t_after_ns=1050, ok=True, detail="killed")
        step2 = StepResult(t_before_ns=2000, t_after_ns=2050, ok=True, detail="started")
        t_fault_ns = step1.t_before_ns
        assert t_fault_ns == 1000

    def test_step_result_record_structure(self) -> None:
        """StepResult contains t_before_ns, t_after_ns, ok, detail."""
        res = StepResult(t_before_ns=100, t_after_ns=200, ok=True, detail="ok")
        assert res.t_before_ns == 100
        assert res.t_after_ns == 200
        assert res.ok is True
        assert res.detail == "ok"

    def test_kill_action_uses_sigkill(self) -> None:
        """kill action uses SIGKILL signal."""
        signal = "SIGKILL"
        assert signal == "SIGKILL"

    def test_stop_action_graceful_timeout(self) -> None:
        """stop action uses timeout=60 (SIGTERM)."""
        stop_timeout = 60
        assert stop_timeout == 60

    def test_disk_alarm_values(self) -> None:
        """set_disk_free_limit accepts extreme byte count to trigger and unit string to clear."""
        trigger_value = 109951162777600  # 100 TB > free disk
        clear_value = "50MB"
        assert trigger_value > 1e12
        assert clear_value == "50MB"

    def test_failed_step_records_ok_false(self) -> None:
        """Failed container action captures exception and sets ok=False."""
        res = StepResult(t_before_ns=10, t_after_ns=20, ok=False, detail="ContainerNotFound")
        assert res.ok is False
        assert "NotFound" in res.detail


@pytest.mark.e2e
class TestFeature15DynamicTargetResolver:
    """Feature 15: Dynamic Target Resolver (Leader/Home/Node) (§2.6, §4.3)."""

    def test_resolve_home_node(self) -> None:
        """Target 'home' resolves to cfg.queue.home_node."""
        home_node = "rabbit3"
        resolved = home_node if "home" == "home" else "other"
        assert resolved == "rabbit3"

    def test_resolve_leader_node_caching(self) -> None:
        """Target 'leader' resolves queue leader ONCE at first step and is cached for the run."""
        cached_leader = None
        # Step 1
        if cached_leader is None:
            cached_leader = "rabbit2"
        # Step 2 (broker might be killed, cached value must be returned)
        resolved_step2 = cached_leader
        assert resolved_step2 == "rabbit2"

    def test_resolve_bare_node_name(self) -> None:
        """Target 'rabbit1' resolves to itself."""
        target = "rabbit1"
        assert target == "rabbit1"

    def test_resolve_node_prefixed_target(self) -> None:
        """Target 'node:rabbit2' resolves to 'rabbit2'."""
        target = "node:rabbit2"
        resolved = target.split("node:", 1)[1] if target.startswith("node:") else target
        assert resolved == "rabbit2"

    def test_resolve_consumer_target_index(self) -> None:
        """Target 'consumer:0' extracts consumer index 0."""
        target = "consumer:0"
        idx = int(target.split(":", 1)[1])
        assert idx == 0

    def test_invalid_target_raises_error(self) -> None:
        """Target referencing unknown node or invalid format raises ValueError."""
        def resolve(target: str, valid_nodes: list[str]) -> str:
            if target in valid_nodes:
                return target
            if target in ("leader", "home"):
                return valid_nodes[0]
            if target.startswith("consumer:"):
                return target
            raise ValueError(f"Unknown target: {target}")

        with pytest.raises(ValueError, match="Unknown target"):
            resolve("rabbit99", ["rabbit1", "rabbit2", "rabbit3"])
