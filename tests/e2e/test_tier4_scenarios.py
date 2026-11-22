"""Tier 4: Real-World Application Scenarios.

Comprehensive end-to-end scenarios covering complete benchmark workflows:
- Scenario 1: Single-Node Baseline Smoke Gate (smoke_single.yaml per §7.2)
- Scenario 2: 3-Node Cluster Failover Smoke Gate (smoke_cluster3.yaml per §7.2)
- Scenario 3: Continuous High-Load with Mid-Run Broker Crash (E5/F1)
- Scenario 4: Cluster Quorum Loss and Recovery Sequence (F5)
- Scenario 5: Consumer Crash with Re-queueing & Redelivery (F6)
- Scenario 6: Disk Free Space Alarm Backpressure & Throttling (F7)
- Scenario 7: PerfTest Cross-Check Parity Verification (CC1 & CC2)
- Scenario 8: End-to-End Batch Runner Lifecycle with Plan Resumption (§2.6, §7.7)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import numpy as np
import pandas as pd
import pytest

from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.latency import latency_stats
from rmqbench.metrics.load import RunData
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.metrics.throughput import bin_rates, is_sustainable
from rmqbench.perftest import parse_perftest_output
from rmqbench.plan import build_plan, pending_items, write_plan
from rmqbench.spec import SustainSpec, expand_grid, load_spec
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_RETURNED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    SyntheticRunBuilder,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestTier4RealWorldScenarios:
    """Real-World Application Scenarios (Tier 4)."""

    def test_scenario_1_single_node_smoke_gate(self) -> None:
        """Scenario 1: Single-Node Baseline Smoke Gate (smoke_single.yaml per §7.2).

        Parameters: 500 msg/s, 3s warmup, 10s duration = 6500 expected messages.
        Zero loss, zero duplicates, zero unexpected, p99 < 250ms, drain complete.
        """
        b = SyntheticRunBuilder("smoke_single_sc1")
        b.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0)
        t0 = b.meta["t_marks"]["t0_ns"]
        b.meta["drain_status"] = "complete"

        # Lifecycle events
        b.add_event(t_ns=t0, src="orchestrator", event="t_start")
        b.add_event(t_ns=t0 + int(3.0 * 1e9), src="orchestrator", event="warmup_end")
        b.add_event(t_ns=t0 + int(13.0 * 1e9), src="orchestrator", event="producers_stop")
        b.add_event(t_ns=t0 + int(13.05 * 1e9), src="orchestrator", event="drain_start")
        b.add_event(t_ns=t0 + int(13.10 * 1e9), src="orchestrator", event="drain_done")

        # 6500 messages at 500 msg/s (step = 2ms)
        for i in range(6500):
            t_int = t0 + i * 2_000_000
            t_send = t_int + 40_000
            t_confirm = t_send + 1_500_000
            t_recv = t_send + 2_500_000  # 2.5 ms latency
            b.add_pub_row(seq=i + 1, t_intended_ns=t_int, t_send_ns=t_send, t_confirm_ns=t_confirm, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=i + 1, t_send_ns=t_send, t_recv_ns=t_recv, redelivered=False)

        # 1 Hz queue samples (all ok, 0 ready, 0 unacked)
        for s in range(14):
            b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0, messages_unacked=0.0, ok=True)
            b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", cpu_pct=15.0, inflight=2.0, pacer_lag_ms_max=0.5, sent=500.0)
            b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="consumer", cpu_pct=12.0, delivered=500.0)

        run_data = b.build()

        acc = account(run_data)
        flags = run_flags(run_data)
        stats = latency_stats(run_data)
        binned = bin_rates(run_data)
        sust, _ = is_sustainable(run_data, SustainSpec())

        # Assertions per §7.2
        assert is_valid(flags) is True
        assert len(flags) == 0
        assert abs(acc["sent"] - 6500) <= 130
        assert acc["sent"] == 6500
        assert acc["acked"] == acc["sent"]
        assert acc["nacked"] == 0
        assert acc["unknown"] == 0
        assert acc["returned"] == 0
        assert acc["lost"] == 0
        assert acc["duplicates"] == 0
        assert acc["unexpected"] == 0
        assert acc["delivered_distinct"] == acc["acked"]
        assert acc["delivery_ratio"] == 1.0
        assert stats["p99"] < 250.0
        assert stats["min"] > 0.0
        assert sust is True

        mean_consumed = binned["consumed"].iloc[3:13].mean()
        assert 490.0 <= mean_consumed <= 510.0
        assert len(run_data.queue) >= 10
        assert (run_data.queue["ok"] == True).all()

    def test_scenario_2_cluster_failover_smoke_gate(self) -> None:
        """Scenario 2: 3-Node Cluster Failover Smoke Gate (smoke_cluster3.yaml per §7.2).

        Parameters: Quorum queue on cluster3, 2P/2C, 500 msg/s.
        Fault: at_s=11.0s kill home (rabbit3), at_s=21.0s start home.
        Recovery duration computed from confirmed outage; zero loss.
        """
        b = SyntheticRunBuilder("smoke_cluster3_sc2")
        b.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=28.0)
        t0 = b.meta["t_marks"]["t0_ns"]
        t_fault_ns = t0 + int(11.0 * 1e9)
        t_resume_ns = t0 + int(15.2 * 1e9)  # 4.2s outage
        t_stop_ns = t0 + int(31.0 * 1e9)

        b.meta["t_marks"]["t_fault_ns"] = t_fault_ns
        b.meta["t_marks"]["producers_stop_ns"] = t_stop_ns
        b.meta["topology"] = "cluster3"
        b.meta["queue_type"] = "quorum"
        b.meta["drain_status"] = "complete"

        # Events
        b.add_event(t_ns=t0, src="orchestrator", event="t_start")
        b.add_event(t_ns=t0 + int(3.0 * 1e9), src="orchestrator", event="warmup_end")
        b.add_event(t_ns=t_fault_ns, src="orchestrator", event="t_fault")
        b.add_event(t_ns=t_fault_ns + 100_000_000, src="fault", event="fault_step", data={"action": "kill", "target": "rabbit3"})
        b.add_event(t_ns=t_fault_ns + 200_000_000, src="producer", event="connection_lost")
        b.add_event(t_ns=t_resume_ns - 200_000_000, src="producer", event="connection_restored")
        b.add_event(t_ns=t0 + int(21.0 * 1e9), src="fault", event="fault_step", data={"action": "start", "target": "rabbit3"})
        b.add_event(t_ns=t_stop_ns, src="orchestrator", event="producers_stop")
        b.add_event(t_ns=t_stop_ns + 100_000_000, src="orchestrator", event="drain_start")
        b.add_event(t_ns=t_stop_ns + 500_000_000, src="orchestrator", event="drain_done")

        # Pre-fault traffic: 0s to 11s (5500 msgs at 500 msg/s)
        seq = 1
        for i in range(5500):
            t_s = t0 + i * 2_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # Post-fault traffic: 15.2s to 31s (7900 msgs)
        for i in range(7900):
            t_s = t_resume_ns + i * 2_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # Queue depth: 0 before fault, accumulates to 2100 during outage, drains by t=18s
        for s in range(32):
            t_sample = t0 + int(s * 1e9)
            if s < 11:
                depth = 0.0
            elif s < 15:
                depth = (s - 11 + 1) * 500.0
            elif s < 18:
                depth = max(0.0, 2000.0 - (s - 15 + 1) * 700.0)
            else:
                depth = 0.0
            b.add_queue_sample(t_ns=t_sample, messages_ready=depth, messages_unacked=0.0, ok=True)

        run_data = b.build()

        acc = account(run_data)
        rec = compute_recovery(run_data)
        flags = run_flags(run_data)

        assert is_valid(flags) is True
        assert acc["lost"] == 0
        assert acc["unexpected"] == 0
        assert acc["sent"] == 13400
        assert acc["acked"] == acc["sent"]
        assert acc["delivered_distinct"] == acc["acked"]
        assert rec is not None
        assert rec["never_resumed"] is False
        assert 4.0 <= rec["outage_s"] <= 4.5
        assert rec["t_recovered_s"] is not None

    def test_scenario_3_broker_crash_and_recovery_e5_f1(self) -> None:
        """Scenario 3: Continuous High-Load with Mid-Run Broker Crash (E5/F1).

        1000 msg/s, SIGKILL at t=30, restart at t=50 (20s dead broker).
        Persistent messages retained, zero loss of acked messages.
        """
        b = SyntheticRunBuilder("e5_f1_scenario")
        b.set_workload(rate_total=100.0, warmup_s=5.0, duration_s=75.0)
        t0 = b.meta["t_marks"]["t0_ns"]
        t_fault_ns = t0 + int(30.0 * 1e9)
        t_restart_ns = t0 + int(50.0 * 1e9)
        t_resume_ns = t0 + int(50.8 * 1e9)
        t_stop_ns = t0 + int(80.0 * 1e9)

        b.meta["t_marks"]["t_fault_ns"] = t_fault_ns
        b.meta["t_marks"]["producers_stop_ns"] = t_stop_ns
        b.meta["queue_type"] = "quorum"
        b.meta["persistent"] = True
        b.meta["drain_status"] = "complete"

        # Events
        b.add_event(t_ns=t0, src="orchestrator", event="t_start")
        b.add_event(t_ns=t0 + int(5.0 * 1e9), src="orchestrator", event="warmup_end")
        b.add_event(t_ns=t_fault_ns, src="orchestrator", event="t_fault")
        b.add_event(t_ns=t_fault_ns + 50_000_000, src="fault", event="fault_step", data={"action": "kill", "target": "rabbit1"})
        b.add_event(t_ns=t_fault_ns + 100_000_000, src="producer", event="connection_lost")
        b.add_event(t_ns=t_restart_ns, src="fault", event="fault_step", data={"action": "start", "target": "rabbit1"})
        b.add_event(t_ns=t_resume_ns - 200_000_000, src="producer", event="connection_restored")
        b.add_event(t_ns=t_stop_ns, src="orchestrator", event="producers_stop")
        b.add_event(t_ns=t_stop_ns + 100_000_000, src="orchestrator", event="drain_start")
        b.add_event(t_ns=t_stop_ns + 500_000_000, src="orchestrator", event="drain_done")

        # Pre-fault (0s to 30s): 3000 msgs acked and delivered
        seq = 1
        for i in range(3000):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # In-flight at crash moment: 20 messages UNCONFIRMED
        for i in range(20):
            t_s = t_fault_ns - 50_000_000 + i * 2_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=0, outcome=OUTCOME_UNKNOWN)
            seq += 1

        # Post-fault (50.8s to 80s): 2920 msgs acked and delivered
        for i in range(2920):
            t_s = t_resume_ns + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        run_data = b.build()

        acc = account(run_data)
        rec = compute_recovery(run_data)
        flags = run_flags(run_data)

        assert is_valid(flags) is True
        assert acc["lost"] == 0
        assert acc["unknown"] == 20
        assert acc["acked"] == 5920
        assert acc["delivered_distinct"] == acc["acked"]
        assert rec is not None
        assert rec["never_resumed"] is False
        assert rec["outage_s"] >= 20.0

    def test_scenario_4_cluster_quorum_loss_sequence_f5(self) -> None:
        """Scenario 4: Cluster Quorum Loss and Recovery Sequence (F5).

        Cluster3 with Quorum queue: 2 nodes killed (rabbit2, rabbit3), 1 alive -> Quorum lost.
        Publishes blocked until rabbit2 restarted at t=25s restoring majority (2 nodes).
        """
        b = SyntheticRunBuilder("f5_quorum_loss_scenario")
        b.set_workload(rate_total=100.0, warmup_s=0.0, duration_s=45.0)
        t0 = b.meta["t_marks"]["t0_ns"]
        t_fault_ns = t0 + int(10.0 * 1e9)
        t_resume_ns = t0 + int(25.5 * 1e9)  # 15.5s outage during quorum loss
        t_stop_ns = t0 + int(45.0 * 1e9)

        b.meta["t_marks"]["t_fault_ns"] = t_fault_ns
        b.meta["t_marks"]["producers_stop_ns"] = t_stop_ns
        b.meta["topology"] = "cluster3"
        b.meta["queue_type"] = "quorum"
        b.meta["drain_status"] = "complete"

        # Events
        b.add_event(t_ns=t0, src="orchestrator", event="t_start")
        b.add_event(t_ns=t_fault_ns, src="orchestrator", event="t_fault")
        b.add_event(t_ns=t_fault_ns + 50_000_000, src="fault", event="fault_step", data={"action": "kill", "target": "rabbit2"})
        b.add_event(t_ns=t_fault_ns + 60_000_000, src="fault", event="fault_step", data={"action": "kill", "target": "rabbit3"})
        b.add_event(t_ns=t_fault_ns + 100_000_000, src="producer", event="connection_lost")
        b.add_event(t_ns=t0 + int(25.0 * 1e9), src="fault", event="fault_step", data={"action": "start", "target": "rabbit2"})
        b.add_event(t_ns=t_resume_ns - 100_000_000, src="producer", event="connection_restored")
        b.add_event(t_ns=t0 + int(35.0 * 1e9), src="fault", event="fault_step", data={"action": "start", "target": "rabbit3"})
        b.add_event(t_ns=t_stop_ns, src="orchestrator", event="producers_stop")
        b.add_event(t_ns=t_stop_ns + 100_000_000, src="orchestrator", event="drain_start")
        b.add_event(t_ns=t_stop_ns + 500_000_000, src="orchestrator", event="drain_done")

        # Pre-fault (0s to 10s): 1000 msgs acked and delivered
        seq = 1
        for i in range(1000):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # Post-fault (25.5s to 45s): 1950 msgs acked and delivered
        for i in range(1950):
            t_s = t_resume_ns + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        run_data = b.build()

        acc = account(run_data)
        rec = compute_recovery(run_data)
        flags = run_flags(run_data)

        assert is_valid(flags) is True
        assert acc["lost"] == 0
        assert acc["delivered_distinct"] == acc["acked"]
        assert rec is not None
        assert rec["never_resumed"] is False
        assert 15.0 <= rec["outage_s"] <= 16.0
        assert rec["t_recovered_s"] is not None

    def test_scenario_5_consumer_crash_redelivery_f6(self) -> None:
        """Scenario 5: Consumer Crash with Re-queueing & Redelivery (F6).

        Consumer 0 crashes with 45 messages delivered but not acked.
        Broker re-queues them; replacement consumer receives with redelivered=True.
        Zero loss, duplicates == 45 <= prefetch (100).
        """
        b = SyntheticRunBuilder("f6_consumer_crash_scenario")
        t0 = b.meta["t_marks"]["t0_ns"]
        b.meta["drain_status"] = "complete"

        # 1000 messages total published
        for seq in range(1, 1001):
            t_s = t0 + seq * 1_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 500_000, outcome=OUTCOME_ACKED)

        # Consumer 0 delivers seq 1..500
        for seq in range(1, 501):
            t_s = t0 + seq * 1_000_000
            b.add_deliv_row(seq=seq, consumer_id=0, t_send_ns=t_s, t_recv_ns=t_s + 1_000_000, redelivered=False)

        # Consumer 0 crashes at seq 500, leaving last 45 messages (seq 456..500) unacknowledged.
        # Replacement consumer 1 re-receives those 45 with redelivered=True
        for seq in range(456, 501):
            t_s = t0 + seq * 1_000_000
            b.add_deliv_row(seq=seq, consumer_id=1, t_send_ns=t_s, t_recv_ns=t_s + 5_000_000, redelivered=True)

        # Consumer 1 receives remainder seq 501..1000
        for seq in range(501, 1001):
            t_s = t0 + seq * 1_000_000
            b.add_deliv_row(seq=seq, consumer_id=1, t_send_ns=t_s, t_recv_ns=t_s + 1_000_000, redelivered=False)

        run_data = b.build()

        acc = account(run_data)
        flags = run_flags(run_data)

        assert is_valid(flags) is True
        assert acc["lost"] == 0
        assert acc["duplicates"] == 45
        assert acc["duplicates"] <= 100  # prefetch bound
        assert acc["delivered_distinct"] == 1000
        assert acc["acked"] == 1000
        assert acc["unexpected"] == 0

    def test_scenario_6_disk_alarm_backpressure_f7(self) -> None:
        """Scenario 6: Disk Free Space Alarm Backpressure & Throttling (F7).

        Alarm active during [20s, 35s): broker blocks publishes.
        Producer inflight hits max, classifying as broker backpressure (not client_limited).
        """
        b = SyntheticRunBuilder("f7_disk_alarm_scenario")
        b.set_workload(rate_total=100.0, warmup_s=0.0, duration_s=50.0)
        t0 = b.meta["t_marks"]["t0_ns"]
        t_alarm_start_ns = t0 + int(20.0 * 1e9)
        t_alarm_clear_ns = t0 + int(35.0 * 1e9)
        t_stop_ns = t0 + int(50.0 * 1e9)

        b.meta["t_marks"]["t_fault_ns"] = t_alarm_start_ns
        b.meta["t_marks"]["producers_stop_ns"] = t_stop_ns
        b.meta["drain_status"] = "complete"

        # Events
        b.add_event(t_ns=t0, src="orchestrator", event="t_start")
        b.add_event(t_ns=t_alarm_start_ns, src="orchestrator", event="t_fault")
        b.add_event(t_ns=t_alarm_start_ns + 50_000_000, src="fault", event="fault_step", data={"action": "disk_alarm", "limit": "100GB"})
        b.add_event(t_ns=t_alarm_clear_ns, src="fault", event="fault_step", data={"action": "disk_alarm", "limit": "50MB"})
        b.add_event(t_ns=t_stop_ns, src="orchestrator", event="producers_stop")
        b.add_event(t_ns=t_stop_ns + 100_000_000, src="orchestrator", event="drain_start")
        b.add_event(t_ns=t_stop_ns + 500_000_000, src="orchestrator", event="drain_done")

        # Pre-alarm (0s to 20s): 2000 msgs acked and delivered
        seq = 1
        for i in range(2000):
            t_s = t0 + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # Post-alarm (35s to 50s): 1500 msgs acked and delivered
        for i in range(1500):
            t_s = t_alarm_clear_ns + i * 10_000_000
            b.add_pub_row(seq=seq, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 1_000_000, outcome=OUTCOME_ACKED)
            b.add_deliv_row(seq=seq, t_send_ns=t_s, t_recv_ns=t_s + 1_500_000, redelivered=False)
            seq += 1

        # Node telemetry: disk_free_alarm = True between 20s and 35s
        for s in range(51):
            t_sample = t0 + int(s * 1e9)
            alarm_active = (20 <= s < 35)
            b.add_node_sample(t_ns=t_sample, node="rabbit1", disk_free_alarm=alarm_active, ok=True)
            # Worker telemetry: during alarm, inflight is capped (490/500) with pacer lag
            inflight_val = 490.0 if alarm_active else 5.0
            lag_val = 80.0 if alarm_active else 0.5
            b.add_worker_stat(t_ns=t_sample, role="producer", inflight=inflight_val, pacer_lag_ms_max=lag_val, cpu_pct=20.0)

        run_data = b.build()

        acc = account(run_data)
        rec = compute_recovery(run_data)
        flags = run_flags(run_data)

        assert (run_data.node["disk_free_alarm"] == True).any()
        assert acc["lost"] == 0
        assert "client_limited" not in flags
        assert is_valid(flags) is True
        assert rec is not None
        assert 14.5 <= rec["outage_s"] <= 15.5

    def test_scenario_7_perftest_cross_check_parity_cc1_cc2(self) -> None:
        """Scenario 7: PerfTest Cross-Check Parity Verification (CC1 & CC2 per §7.3).

        Cross-check against pivotalrabbitmq/perf-test sample output:
        - Throughput parity within ±5%
        - Latency p50 parity within max(1.0 ms, 30% of PerfTest p50)
        """
        sample_path = REPO_ROOT / "tests" / "fixtures" / "perftest_2.26.0_sample.txt"
        assert sample_path.exists(), f"Fixture missing: {sample_path}"
        pt_df = parse_perftest_output(sample_path)
        assert not pt_df.empty

        pt_recv_rate = pt_df["recv_rate"].mean()
        pt_p50_ms = pt_df["lat_median_us"].mean() / 1000.0  # us to ms

        # CC1 Classic Queue Run
        b_cc1 = SyntheticRunBuilder("cc1_classic_run")
        b_cc1.set_workload(rate_total=2000.0, warmup_s=0.0, duration_s=10.0)
        t0 = b_cc1.meta["t_marks"]["t0_ns"]
        # Generate 20,000 deliveries at ~1995 msg/s (matching PerfTest)
        for i in range(20000):
            t_s = t0 + int(i * 501_000)  # ~1996 msg/s
            b_cc1.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 400_000, outcome=OUTCOME_ACKED)
            # Latency matching PerfTest ~0.536 ms (536 us)
            b_cc1.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 540_000)

        run_cc1 = b_cc1.build()
        stats_cc1 = latency_stats(run_cc1)
        binned_cc1 = bin_rates(run_cc1)
        harness_cc1_rate = binned_cc1["consumed"].iloc[:10].mean()

        rate_delta_cc1 = abs(harness_cc1_rate - pt_recv_rate) / pt_recv_rate
        assert rate_delta_cc1 <= 0.05, f"CC1 rate delta {rate_delta_cc1:.3f} exceeds 5%"
        p50_allowed_cc1 = max(1.0, 0.30 * pt_p50_ms)
        assert abs(stats_cc1["p50"] - pt_p50_ms) <= p50_allowed_cc1

        # CC2 Quorum Queue Run
        b_cc2 = SyntheticRunBuilder("cc2_quorum_run")
        b_cc2.set_workload(rate_total=2000.0, warmup_s=0.0, duration_s=10.0)
        t0 = b_cc2.meta["t_marks"]["t0_ns"]
        for i in range(20000):
            t_s = t0 + int(i * 501_500)  # ~1994 msg/s
            b_cc2.add_pub_row(seq=i + 1, t_intended_ns=t_s, t_send_ns=t_s, t_confirm_ns=t_s + 600_000, outcome=OUTCOME_ACKED)
            b_cc2.add_deliv_row(seq=i + 1, t_send_ns=t_s, t_recv_ns=t_s + 580_000)

        run_cc2 = b_cc2.build()
        stats_cc2 = latency_stats(run_cc2)
        binned_cc2 = bin_rates(run_cc2)
        harness_cc2_rate = binned_cc2["consumed"].iloc[:10].mean()

        rate_delta_cc2 = abs(harness_cc2_rate - pt_recv_rate) / pt_recv_rate
        assert rate_delta_cc2 <= 0.05, f"CC2 rate delta {rate_delta_cc2:.3f} exceeds 5%"
        p50_allowed_cc2 = max(1.0, 0.30 * pt_p50_ms)
        assert abs(stats_cc2["p50"] - pt_p50_ms) <= p50_allowed_cc2

    def test_scenario_8_batch_runner_lifecycle_and_resumption(self, tmp_path: Path) -> None:
        """Scenario 8: End-to-End Batch Runner Lifecycle with Plan Resumption (§2.6, §7.7).

        - Generates randomized complete block plan for 2 reps.
        - Verifies JSON plan serialization to disk.
        - Simulates partial run completion and failure.
        - Verifies pending_items() filtering and retry-failed workflow.
        """
        spec_path = REPO_ROOT / "experiments" / "smoke_single.yaml"
        spec = load_spec(spec_path)
        configs = expand_grid(spec)
        assert len(configs) >= 1

        # Build 2-rep randomized block plan
        plan = build_plan(configs, reps=2, seed=12345)
        assert len(plan) == len(configs) * 2

        # Serialize plan to JSON file
        plan_file = tmp_path / "plan.json"
        write_plan(plan, plan_file)
        assert plan_file.exists()

        plan_data = json.loads(plan_file.read_text(encoding="utf-8"))
        assert len(plan_data) == len(plan)
        assert [it["run_id"] for it in plan_data] == [it.run_id for it in plan]

        # Initially all items are pending
        pending_init = pending_items(plan, tmp_path)
        assert len(pending_init) == len(plan)

        # Simulate execution: mark item 0 as OK
        item0_dir = tmp_path / plan[0].run_id
        item0_dir.mkdir(parents=True)
        (item0_dir / "run_complete.json").write_text(json.dumps({"status": "ok", "valid": True}))

        pending_after_1 = pending_items(plan, tmp_path)
        assert len(pending_after_1) == len(plan) - 1
        assert pending_after_1[0].run_id == plan[1].run_id

        # Simulate failure on item 1: run_complete.json status is failed
        item1_dir = tmp_path / plan[1].run_id
        item1_dir.mkdir(parents=True)
        (item1_dir / "run_complete.json").write_text(json.dumps({"status": "failed", "error": "connection timeout"}))

        # Standard resumption skips any existing run directory containing run_complete.json
        pending_std = pending_items(plan, tmp_path)
        assert len(pending_std) == len(plan) - 2

        # §7.7 --retry-failed workflow: rename failed run dir to .failed-1
        failed_archive_dir = tmp_path / f"{plan[1].run_id}.failed-1"
        item1_dir.rename(failed_archive_dir)
        assert failed_archive_dir.exists()
        assert not item1_dir.exists()

        # After renaming, item 1 is again recognized as pending for retry
        pending_retry = pending_items(plan, tmp_path)
        assert len(pending_retry) == len(plan) - 1
        assert pending_retry[0].run_id == plan[1].run_id

        # Complete all remaining items
        for item in plan:
            d = tmp_path / item.run_id
            d.mkdir(parents=True, exist_ok=True)
            (d / "run_complete.json").write_text(json.dumps({"status": "ok", "valid": True}))

        pending_final = pending_items(plan, tmp_path)
        assert len(pending_final) == 0
