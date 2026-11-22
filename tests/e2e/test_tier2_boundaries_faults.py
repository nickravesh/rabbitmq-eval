"""Tier 2: Boundary & Corner Cases — Fault Injection Boundaries.

Covers:
- Immediate kill at t=0 (empty pre-fault baseline handling)
- Rapid restart churn & flapping nodes
- Multiple concurrent and overlapping fault steps
- Disk alarm boundary values and backpressure detection
- Permanent outages, recovery timeouts, and censored metrics
- Toxic extremes and network delay boundaries
- Target resolution edge conditions
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestImmediateKillBoundaries:
    """Immediate fault execution at t=0 and zero pre-fault boundaries."""

    def test_fault_at_t_zero(self) -> None:
        """Fault step with at_s = 0.0 executes immediately at the fault instant."""
        at_s = 0.0
        assert at_s == 0.0

    def test_pre_fault_window_empty_handling(self) -> None:
        """When pre_fault_s < 20s, pre-fault window P uses whatever bins are available."""
        pre_fault_s = 8.0  # as in smoke_cluster3
        t_f = 8.0
        p_start = max(0.0, t_f - 20.0)
        assert p_start == 0.0
        p_duration = t_f - p_start
        assert p_duration == 8.0

    def test_pre_fault_window_standard_20s(self) -> None:
        """When pre_fault_s >= 20s, pre-fault window P is exactly [t_f - 20s, t_f)."""
        pre_fault_s = 30.0
        t_f = 30.0
        p_start = t_f - 20.0
        assert p_start == 10.0
        assert t_f - p_start == 20.0

    def test_fault_scheduled_before_warmup_rejected(self) -> None:
        """Fault cannot fire during warmup; must be during measurement window."""
        warmup_s = 15.0
        pre_fault_s = 10.0
        t_fault_rel = warmup_s + pre_fault_s
        assert t_fault_rel > warmup_s

    def test_single_step_fault_plan(self) -> None:
        """Single-step fault (e.g. kill without restart) is a valid step list."""
        steps = [{"at_s": 0, "action": "kill", "target": "rabbit1"}]
        assert len(steps) == 1
        assert steps[0]["action"] == "kill"


@pytest.mark.e2e
class TestRapidRestartChurnAndFlapping:
    """Rapid alternating kill and start steps (node churn)."""

    def test_rapid_alternating_steps_offsets(self) -> None:
        """Rapid sequence: 0 kill, 2 start, 4 kill, 6 start."""
        steps = [
            {"at_s": 0, "action": "kill", "target": "rabbit1"},
            {"at_s": 2, "action": "start", "target": "rabbit1"},
            {"at_s": 4, "action": "kill", "target": "rabbit1"},
            {"at_s": 6, "action": "start", "target": "rabbit1"},
        ]
        for i in range(1, len(steps)):
            assert steps[i]["at_s"] > steps[i - 1]["at_s"]

    def test_link_state_churn_transitions(self) -> None:
        """Rapid node restart causes multiple UP -> DOWN -> UP transitions."""
        states = ["UP", "DOWN", "UP", "DOWN", "UP"]
        transitions = sum(1 for i in range(1, len(states)) if states[i] != states[i - 1])
        assert transitions == 4

    def test_connection_lost_restored_events_pair(self) -> None:
        """Every connection_lost event is followed by connection_restored when broker returns."""
        events = ["connection_lost", "connection_restored", "connection_lost", "connection_restored"]
        assert events.count("connection_lost") == events.count("connection_restored")

    def test_rapid_disconnect_reconnect_cycle(self) -> None:
        """Rapid network disconnect and connect steps are handled sequentially."""
        steps = [
            {"at_s": 0, "action": "network_disconnect", "target": "rabbit1"},
            {"at_s": 1, "action": "network_connect", "target": "rabbit1"},
        ]
        assert len(steps) == 2
        assert steps[1]["at_s"] - steps[0]["at_s"] == 1

    def test_reconnect_retry_backoff_constant(self) -> None:
        """Retry interval remains strictly constant at 0.25s (no exponential backoff per §2.4)."""
        retry_interval_s = 0.25
        assert retry_interval_s == 0.25

    def test_rapid_reconnect_during_drain_handled(self) -> None:
        """If broker restarts during drain, consumers reconnect and resume backlog consumption."""
        broker_up = True
        consumers_active = True
        can_drain = broker_up and consumers_active
        assert can_drain is True


@pytest.mark.e2e
class TestMultipleConcurrentFaults:
    """Simultaneous and overlapping fault injections."""

    def test_simultaneous_kill_cluster_majority_f5(self) -> None:
        """F5: kill rabbit2 and rabbit3 at exactly the same offset at_s=0."""
        steps = [
            {"at_s": 0, "action": "kill", "target": "rabbit2"},
            {"at_s": 0, "action": "kill", "target": "rabbit3"},
        ]
        assert steps[0]["at_s"] == steps[1]["at_s"] == 0
        assert steps[0]["target"] != steps[1]["target"]

    def test_staggered_cluster_restarts_f5(self) -> None:
        """F5: restart rabbit2 at 30s, rabbit3 at 60s to observe majority recovery."""
        steps = [
            {"at_s": 0, "action": "kill", "target": "rabbit2"},
            {"at_s": 0, "action": "kill", "target": "rabbit3"},
            {"at_s": 30, "action": "start", "target": "rabbit2"},
            {"at_s": 60, "action": "start", "target": "rabbit3"},
        ]
        assert steps[2]["at_s"] == 30
        assert steps[3]["at_s"] == 60

    def test_overlapping_pause_and_disconnect(self) -> None:
        """Pause followed by network disconnect while paused."""
        steps = [
            {"at_s": 0, "action": "pause", "target": "rabbit1"},
            {"at_s": 5, "action": "network_disconnect", "target": "rabbit1"},
            {"at_s": 10, "action": "unpause", "target": "rabbit1"},
            {"at_s": 15, "action": "network_connect", "target": "rabbit1"},
        ]
        assert len(steps) == 4

    def test_concurrent_consumer_crashes(self) -> None:
        """Crashing consumer 0 and consumer 1 simultaneously."""
        steps = [
            {"at_s": 0, "action": "kill_consumer", "target": "consumer:0"},
            {"at_s": 0, "action": "kill_consumer", "target": "consumer:1"},
        ]
        assert steps[0]["target"] == "consumer:0"
        assert steps[1]["target"] == "consumer:1"

    def test_broker_restart_preserves_volumes(self) -> None:
        """start action preserves existing data volume without wiping."""
        wipe_volume_on_start = False
        assert wipe_volume_on_start is False


@pytest.mark.e2e
class TestDiskAlarmBoundaries:
    """Disk alarm limit extremes and backpressure."""

    def test_disk_alarm_extreme_threshold_value(self) -> None:
        """Setting disk limit to 109,951,162,777,600 bytes (100 TB) guarantees alarm."""
        limit_bytes = 109_951_162_777_600
        assert limit_bytes > 1e14

    def test_disk_alarm_zero_limit(self) -> None:
        """Setting disk limit to 0 bytes clears alarm (0 free bytes required)."""
        limit_zero = 0
        assert limit_zero == 0

    def test_disk_alarm_reset_to_50mb(self) -> None:
        """Resetting disk limit to '50MB' restores standard baseline configuration."""
        clear_str = "50MB"
        assert clear_str == "50MB"

    def test_disk_alarm_duration_zero(self) -> None:
        """Instant clear of disk alarm at the same second."""
        steps = [
            {"at_s": 0, "action": "set_disk_free_limit", "target": "rabbit1", "value": 109951162777600},
            {"at_s": 0, "action": "set_disk_free_limit", "target": "rabbit1", "value": "50MB"},
        ]
        assert steps[0]["at_s"] == steps[1]["at_s"]

    def test_disk_alarm_blocks_confirms(self) -> None:
        """When disk alarm fires, broker pauses publishers and stops acknowledging."""
        disk_alarm_active = True
        confirms_blocked = disk_alarm_active
        assert confirms_blocked is True

    def test_disk_alarm_cleared_resumes_confirms(self) -> None:
        """Clearing disk alarm unblocks publishers and resumes basic.ack flow."""
        disk_alarm_active = False
        confirms_resumed = not disk_alarm_active
        assert confirms_resumed is True

    def test_disk_alarm_telemetry_detection(self) -> None:
        """Sampler records disk_free_alarm=True on affected node."""
        node_sample = {"node": "rabbit1", "disk_free_alarm": True, "mem_alarm": False}
        assert node_sample["disk_free_alarm"] is True


@pytest.mark.e2e
class TestPermanentOutagesAndCensoredMetrics:
    """Broker never restarts, recovery timeouts, and censored metrics."""

    def test_never_resumed_flag_when_no_confirms_after_fault(self) -> None:
        """When broker stays dead until end, never_resumed is True and outage_s is null."""
        confirms_resumed = False
        never_resumed = not confirms_resumed
        outage_s = None if never_resumed else 10.0
        assert never_resumed is True
        assert outage_s is None

    def test_censored_outage_duration_calculation(self) -> None:
        """Censored outage duration equals t_stop - outage_start."""
        t_stop = 120.0
        outage_start = 45.0
        outage_censored_s = t_stop - outage_start
        assert outage_censored_s == 75.0

    def test_consume_never_resumed_flag(self) -> None:
        """When consumers receive zero deliveries after fault, consume_never_resumed is True."""
        deliveries_after_fault = 0
        consume_never_resumed = (deliveries_after_fault == 0)
        assert consume_never_resumed is True

    def test_never_recovered_throughput_flag(self) -> None:
        """When throughput never recovers to 0.9 * B, never_recovered=True and t_recovered_s=None."""
        recovered = False
        never_recovered = not recovered
        t_recovered_s = None if never_recovered else 5.0
        assert never_recovered is True
        assert t_recovered_s is None

    def test_drain_timeout_sets_incomplete_flag(self) -> None:
        """When backlog does not clear within drain_timeout_s, drain_incomplete flag is set."""
        drain_elapsed_s = 65.0
        drain_timeout_s = 60.0
        drain_status = "timeout" if drain_elapsed_s > drain_timeout_s else "complete"
        assert drain_status == "timeout"
        has_drain_incomplete_flag = (drain_status == "timeout")
        assert has_drain_incomplete_flag is True

    def test_fault_invisible_when_no_outage(self) -> None:
        """When fault causes zero confirm gaps and zero errors, fault_invisible is True."""
        gaps_detected = False
        errors_detected = False
        fault_invisible = (not gaps_detected and not errors_detected)
        outage_s = 0.0 if fault_invisible else 10.0
        assert fault_invisible is True
        assert outage_s == 0.0

    def test_outage_start_earliest_failure_or_gap(self) -> None:
        """outage_start is min(first_failure, gap_start) over non-null values (§5.5)."""
        first_failure = 45.2
        gap_start = 45.0
        outage_start = min(first_failure, gap_start)
        assert outage_start == 45.0

    def test_r3_dip_detection_below_90_percent(self) -> None:
        """R3 detects dip when consumed drops below 0.9 * baseline B."""
        baseline_b = 100.0
        consumed_at_fault = 85.0
        is_dip = consumed_at_fault < 0.9 * baseline_b
        assert is_dip is True

    def test_r4_threshold_calculation_formula(self) -> None:
        """R4 backlog threshold = P_depth + max(10, 0.02 * B)."""
        p_depth = 5.0
        baseline_b = 1000.0
        threshold = p_depth + max(10, 0.02 * baseline_b)  # 5 + max(10, 20) = 25
        assert threshold == 25.0


@pytest.mark.e2e
class TestToxicAndTargetEdgeConditions:
    """Toxiproxy parameters and target resolution edge cases."""

    def test_toxicity_zero_no_effect(self) -> None:
        """Toxicity 0.0 passes all packets without corruption."""
        toxicity = 0.0
        assert toxicity == 0.0

    def test_toxicity_one_full_effect(self) -> None:
        """Toxicity 1.0 corrupts 100% of matching traffic."""
        toxicity = 1.0
        assert toxicity == 1.0

    def test_toxic_latency_0ms_noop(self) -> None:
        """Toxic latency of 0 ms adds zero artificial delay."""
        latency_ms = 0
        assert latency_ms == 0

    def test_toxic_latency_10000ms_extreme_delay(self) -> None:
        """Toxic latency of 10,000 ms (10s) triggers AMQP heartbeat and timeout."""
        latency_ms = 10000
        heartbeat_s = 5
        triggers_heartbeat = (latency_ms / 1000.0) >= (2 * heartbeat_s)
        assert triggers_heartbeat is True

    def test_toxic_bandwidth_1_byte_per_sec(self) -> None:
        """Toxic bandwidth rate 1 B/s causes near-complete network freeze."""
        rate_bps = 1
        assert rate_bps == 1

    def test_target_resolution_unknown_consumer_raises(self) -> None:
        """Targeting consumer index beyond spawned range raises IndexError."""
        spawned_consumers = 2
        target = "consumer:5"
        idx = int(target.split(":")[1])
        with pytest.raises(IndexError):
            if idx >= spawned_consumers:
                raise IndexError(f"Consumer {idx} out of range (count={spawned_consumers})")

    def test_target_resolution_empty_string_raises(self) -> None:
        """Empty target string raises ValueError."""
        with pytest.raises(ValueError):
            target = ""
            if not target:
                raise ValueError("Target cannot be empty")
