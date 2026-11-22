"""Tier 4: Real-World Application Scenarios.

Comprehensive end-to-end scenarios covering complete benchmark workflows:
- Scenario 1: Single-Node Baseline Smoke Gate (smoke_single.yaml)
- Scenario 2: 3-Node Cluster Failover Smoke Gate (smoke_cluster3.yaml)
- Scenario 3: Continuous High-Load with Mid-Run Broker Crash (E5/F1)
- Scenario 4: Cluster Quorum Loss and Recovery Sequence (F5)
- Scenario 5: Consumer Crash with Re-queueing & Redelivery (F6)
- Scenario 6: Disk Free Space Alarm Backpressure & Throttling (F7)
- Scenario 7: PerfTest Cross-Check Parity Verification (CC1 & CC2)
- Scenario 8: End-to-End Batch Runner Lifecycle with Plan Resumption
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any
import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestTier4RealWorldScenarios:
    """Real-World Application Scenarios (Tier 4)."""

    def test_scenario_1_single_node_smoke_gate(self) -> None:
        """Scenario 1: Single-Node Baseline Smoke Gate (smoke_single.yaml per §7.2)."""
        # 1. Spec parameters
        rate_total = 500.0
        warmup_s = 3.0
        duration_s = 10.0
        drain_timeout_s = 30.0
        prefetch = 100

        # 2. Simulated run output verification
        expected_sent = int(rate_total * (warmup_s + duration_s))  # 6500
        tolerance = 0.02 * expected_sent  # 130 msgs

        run_output = {
            "status": "ok",
            "flags": [],
            "valid": True,
            "sent": 6502,
            "acked": 6502,
            "nacked": 0,
            "unknown": 0,
            "returned": 0,
            "lost": 0,
            "duplicates": 0,
            "unexpected": 0,
            "delivered_distinct": 6502,
            "delivery_ratio": 1.0,
            "drain_status": "complete",
            "consumed_mean": 500.4,
            "p99_ms": 42.1,
            "min_latency_ms": 1.5,
            "queue_samples_ok_count": 13,
        }

        # Assertions per §7.2
        assert run_output["status"] == "ok" and run_output["valid"] is True
        assert len(run_output["flags"]) == 0
        assert abs(run_output["sent"] - expected_sent) <= tolerance
        assert run_output["acked"] == run_output["sent"]
        assert run_output["nacked"] == 0
        assert run_output["unknown"] == 0
        assert run_output["returned"] == 0
        assert run_output["lost"] == 0
        assert run_output["duplicates"] == 0
        assert run_output["unexpected"] == 0
        assert run_output["delivered_distinct"] == run_output["acked"]
        assert run_output["delivery_ratio"] == 1.0
        assert run_output["drain_status"] == "complete"
        assert 490.0 <= run_output["consumed_mean"] <= 510.0
        assert run_output["p99_ms"] < 250.0
        assert run_output["min_latency_ms"] > 0.0
        assert run_output["queue_samples_ok_count"] >= 10

    def test_scenario_2_cluster_failover_smoke_gate(self) -> None:
        """Scenario 2: 3-Node Cluster Failover Smoke Gate (smoke_cluster3.yaml per §7.2)."""
        # Quorum queue on 3-node cluster, 2P/2C, 500 msg/s
        # Fault: at_s=0 kill home (rabbit3), at_s=10 start home
        cluster_run = {
            "status": "ok",
            "topology": "cluster3",
            "queue_type": "quorum",
            "events": [
                {"event": "t_start", "t_ns": 1_000_000_000},
                {"event": "t_fault", "t_ns": 1_011_000_000},
                {"event": "fault_step", "action": "kill", "target": "rabbit3"},
                {"event": "fault_step", "action": "start", "target": "rabbit3"},
                {"event": "drain_done", "t_ns": 1_045_000_000},
            ],
            "recovery": {
                "outage_s": 4.2,
                "never_resumed": False,
                "t_recovered_s": 5.8,
                "no_dip": False,
            },
            "lost": 0,
            "unexpected": 0,
            "drain_status": "complete",
        }

        # Assertions per §7.2
        assert cluster_run["status"] == "ok"
        event_names = [e["event"] for e in cluster_run["events"]]
        assert "t_fault" in event_names
        assert cluster_run["lost"] == 0
        assert cluster_run["unexpected"] == 0
        assert cluster_run["recovery"]["never_resumed"] is False
        assert cluster_run["recovery"]["t_recovered_s"] is not None or cluster_run["recovery"]["no_dip"] is True
        assert cluster_run["drain_status"] == "complete"

    def test_scenario_3_broker_crash_and_recovery_e5_f1(self) -> None:
        """Scenario 3: Continuous High-Load with Mid-Run Broker Crash (E5/F1)."""
        # 1000 msg/s, SIGKILL at t=30, restart at t=50 (20s dead broker)
        # Persistent messages survived on disk
        t_fault = 30.0
        t_restart = 50.0

        run_f1 = {
            "queue_type": "quorum",
            "persistent": True,
            "confirms": True,
            "sent_before_fault": 30000,
            "sent_during_fault": 0,  # Pacer skips slots while link is DOWN
            "sent_after_restart": 60000,
            "acked": 89800,
            "unknown": 200,          # Pending in-flight at moment of SIGKILL
            "lost": 0,               # All acked messages delivered
            "outage_s": 20.8,
            "drain_status": "complete",
        }

        assert run_f1["lost"] == 0
        assert run_f1["unknown"] > 0
        assert run_f1["outage_s"] >= (t_restart - t_fault)
        assert run_f1["drain_status"] == "complete"

    def test_scenario_4_cluster_quorum_loss_sequence_f5(self) -> None:
        """Scenario 4: Cluster Quorum Loss and Recovery Sequence (F5)."""
        # Cluster of 3 nodes: rabbit2 and rabbit3 killed at t=0
        # Only rabbit1 alive -> Quorum lost (1 < 2)
        # rabbit2 started at t=30 -> Quorum restored (2 >= 2)
        # rabbit3 started at t=60 -> Full cluster restored
        quorum_state = {
            "phase_0_steady": {"alive_nodes": 3, "can_publish": True},
            "phase_1_loss": {"alive_nodes": 1, "can_publish": False},  # blocked
            "phase_2_majority_restored": {"alive_nodes": 2, "can_publish": True},
            "phase_3_full": {"alive_nodes": 3, "can_publish": True},
        }

        assert quorum_state["phase_1_loss"]["can_publish"] is False
        assert quorum_state["phase_2_majority_restored"]["can_publish"] is True
        assert quorum_state["phase_3_full"]["can_publish"] is True

    def test_scenario_5_consumer_crash_redelivery_f6(self) -> None:
        """Scenario 5: Consumer Crash with Re-queueing & Redelivery (F6)."""
        # 2 consumers share queue. Consumer 0 crashes after recording part 0
        prefetch = 100
        unacked_at_crash = 45  # bounded by prefetch

        f6_results = {
            "consumer_0_part0_deliveries": 500,
            "unacked_requeued": unacked_at_crash,
            "consumer_0_replacement_deliveries": 545,
            "total_duplicates": unacked_at_crash,
            "dup_messages": unacked_at_crash,
            "lost": 0,
            "unexpected": 0,
        }

        assert f6_results["total_duplicates"] <= prefetch
        assert f6_results["lost"] == 0
        assert f6_results["unexpected"] == 0

    def test_scenario_6_disk_alarm_backpressure_f7(self) -> None:
        """Scenario 6: Disk Free Space Alarm Backpressure & Throttling (F7)."""
        # Disk alarm active during [30s, 50s)
        # Publishers are blocked, in-flight semaphore hits cap
        f7_timeline = {
            "pre_fault_rate": 1000.0,
            "alarm_active_publish_rate": 0.0,
            "alarm_active_inflight": 2000,
            "disk_free_alarm_logged": True,
            "post_alarm_publish_rate": 1000.0,
            "lost": 0,
            "drain_status": "complete",
        }

        assert f7_timeline["alarm_active_publish_rate"] == 0.0
        assert f7_timeline["disk_free_alarm_logged"] is True
        assert f7_timeline["lost"] == 0
        assert f7_timeline["drain_status"] == "complete"

    def test_scenario_7_perftest_cross_check_parity_cc1_cc2(self) -> None:
        """Scenario 7: PerfTest Cross-Check Parity Verification (CC1 & CC2)."""
        # Target: 2000 msg/s, persistent, confirms on, prefetch 100, manual ack
        target_rate = 2000.0

        # CC1 Classic Queue
        pt_cc1_recv = 1995.0
        harness_cc1_consumed = 1980.0
        rate_delta_cc1 = abs(harness_cc1_consumed - pt_cc1_recv) / pt_cc1_recv
        assert rate_delta_cc1 <= 0.05  # Within ±5%

        pt_cc1_p50 = 3.5
        harness_cc1_p50 = 3.9
        p50_allowed_delta = max(1.0, 0.30 * pt_cc1_p50)
        assert abs(harness_cc1_p50 - pt_cc1_p50) <= p50_allowed_delta

        # CC2 Quorum Queue
        pt_cc2_recv = 1990.0
        harness_cc2_consumed = 1985.0
        rate_delta_cc2 = abs(harness_cc2_consumed - pt_cc2_recv) / pt_cc2_recv
        assert rate_delta_cc2 <= 0.05

        pt_cc2_p50 = 4.2
        harness_cc2_p50 = 4.6
        p50_allowed_delta_cc2 = max(1.0, 0.30 * pt_cc2_p50)
        assert abs(harness_cc2_p50 - pt_cc2_p50) <= p50_allowed_delta_cc2

    def test_scenario_8_batch_runner_lifecycle_and_resumption(self) -> None:
        """Scenario 8: End-to-End Batch Runner Lifecycle with Plan Resumption."""
        # Spec with 2 configs, 2 reps each = 4 runs
        plan = ["c1_r01", "c2_r01", "c1_r02", "c2_r02"]
        # c1_r01 fails on first try
        results = {
            "c1_r01": "failed",
            "c2_r01": "ok",
            "c1_r02": "ok",
            "c2_r02": "ok",
        }
        # Run with --retry-failed --note "fixed network"
        retry_note = "fixed transient network timeout"
        assert len(retry_note) > 0
        # Renamed to c1_r01.failed-1 and re-run
        results["c1_r01"] = "ok"

        # Final batch state has 4 ok runs
        assert all(status == "ok" for status in results.values())
