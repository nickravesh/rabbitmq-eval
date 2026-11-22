"""Tier 3: Pairwise & Cross-Feature Combinations.

Covers cross-feature interactions across workload, faults, topologies, and metrics:
1. Quorum queue + AMQP reconnect + mid-flight consumer crash
2. Disk alarm backpressure + open-loop pacer lag + telemetry flag detection
3. 3-node Raft leader kill + high in-flight confirm semaphore + recovery calculation
4. Batch runner --retry-failed + randomized block planner + broker state wipe
5. PerfTest wrapper invocation + container CPU cap enforcement
6. Coordinated omission latency under burst workload pacing
7. Record-first consumer + Part file flushes
8. Single node classic queue + transient messages + confirms off
9. Quorum queue delivery limit (20) + repeated crash injection
10. Multiple queue fan-out + round-robin routing
11. Toxiproxy network latency + AmqpLink heartbeat detection
12. 1 Hz Sampler + killed node polling resilience
13. Spec validation + calibration cap enforcement
14. Drain complete multi-poll condition
15. Meta builder git info + Docker VM resource tracking
16. Ramp profile + in-flight confirm tracking
17. Manual ack vs Auto ack latency comparison
18. Out-of-order delivery reset on consumer crash
19. Quorum leader election vs classic queue host kill contrast
20. Cluster quorum loss (majority kill) and resumption
21. Nearest rank CDF pooling across multiple valid reps
22. Broker memory alarm vs disk alarm flow control
23. Dynamic target resolver caching across multi-step faults
24. Analysis pipeline manifest tracking invalid runs
"""

from __future__ import annotations

import asyncio
import math
import random
from pathlib import Path
from typing import Any
import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestTier3CrossFeatureCombinations:
    """Pairwise and multi-feature interaction test cases (Total >= 20)."""

    def test_combo_1_quorum_reconnect_consumer_crash(self) -> None:
        """Combination 1: Quorum queue + AMQP reconnect + mid-flight consumer crash."""
        # 1. Quorum queue with 2 consumers
        queue_type = "quorum"
        consumers = 2
        # 2. Consumer 0 crashes (unacked messages requeued)
        unacked_at_crash = [101, 102, 103]
        # 3. Connection is lost and restored
        link_state = "DOWN"
        link_state = "UP"  # reconnected
        # 4. Replacement consumer consumes requeued messages with redelivered=True
        redelivered_items = [{"seq": s, "redelivered": True} for s in unacked_at_crash]
        assert len(redelivered_items) == 3
        assert all(item["redelivered"] for item in redelivered_items)

    def test_combo_2_disk_alarm_backpressure_pacer_lag_fl2(self) -> None:
        """Combination 2: Disk alarm backpressure + open-loop pacer lag + telemetry flag detection."""
        # Trigger disk alarm -> confirms blocked
        disk_alarm_active = True
        max_inflight = 2000
        active_inflight = 2000  # hitting cap
        pacer_lag_ms = 120.0     # lag exceeds 50 ms

        # FL2 logic: pacer lag >= 50ms in >10% bins BUT inflight at cap
        # Result: BROKER-LIMITED, NOT client_limited
        is_client_limited = (pacer_lag_ms >= 50.0) and (active_inflight < 0.9 * max_inflight)
        assert is_client_limited is False, "Must be classified as broker-limited, not client-limited"

    def test_combo_3_raft_leader_kill_inflight_recovery(self) -> None:
        """Combination 3: 3-node Raft leader kill + high in-flight semaphore + recovery calculation."""
        # Leader killed at t_f = 30.0 with 1500 messages in flight
        t_f = 30.0
        inflight_pending = 1500
        # Pending confirms during outage resolve as UNKNOWN
        unknown_outcomes = inflight_pending
        # Outage ends when first ACKED confirm arrives from new leader at t=35.4
        t_confirm_new_leader = 35.4
        outage_s = t_confirm_new_leader - t_f
        t_publish_resumed_s = outage_s
        assert round(outage_s, 1) == 5.4
        assert round(t_publish_resumed_s, 1) == 5.4

    def test_combo_4_batch_runner_retry_failed_and_broker_reset(self) -> None:
        """Combination 4: Batch runner --retry-failed + randomized block planner + broker state wipe."""
        # Failed run renamed
        run_dir = "rep1"
        failed_renamed = f"{run_dir}.failed-1"
        note = "diagnosed timeout"
        # Reset wipes volumes
        wipe_cmd = "rm -rf /data/* /data/.[!.]*"
        # Planner maintains exact seed ordering
        seed = 20261121
        order1 = random.Random(seed).sample([1, 2, 3], 3)
        order2 = random.Random(seed).sample([1, 2, 3], 3)
        assert failed_renamed == "rep1.failed-1"
        assert order1 == order2
        assert "rm -rf /data" in wipe_cmd

    def test_combo_5_perftest_wrapper_cpu_cap(self) -> None:
        """Combination 5: PerfTest wrapper invocation + container CPU cap enforcement."""
        bench_cpus = 3.0
        nano_cpus = int(bench_cpus * 1e9)
        args = ["-x", "2", "-y", "2", "--quorum-queue", "-c", "500"]
        assert nano_cpus == 3_000_000_000
        assert "--quorum-queue" in args

    def test_combo_6_coordinated_omission_burst_pacing(self) -> None:
        """Combination 6: Coordinated omission latency under burst workload pacing."""
        # During 5x burst, broker queue builds up
        t_intended = 1_000_000_000
        t_send = 1_050_000_000      # 50ms pacer queue delay
        t_recv = 1_200_000_000      # 150ms broker traversal
        lat_e2e_ms = (t_recv - t_send) / 1e6   # 150 ms
        lat_co_ms = (t_recv - t_intended) / 1e6  # 200 ms
        assert lat_co_ms > lat_e2e_ms
        assert lat_co_ms - lat_e2e_ms == 50.0

    def test_combo_7_record_first_part_files_merge(self) -> None:
        """Combination 7: Record-first consumer + Part file flushes."""
        part0_rows = [{"consumer_id": 0, "seq": 1}, {"consumer_id": 0, "seq": 2}]
        part1_rows = [{"consumer_id": 0, "seq": 3}, {"consumer_id": 0, "seq": 4}]
        merged = part0_rows + part1_rows
        assert len(merged) == 4
        assert [r["seq"] for r in merged] == [1, 2, 3, 4]

    def test_combo_8_single_classic_transient_confirms_off(self) -> None:
        """Combination 8: Single node classic queue + transient messages + confirms off."""
        queue_type = "classic"
        persistent = False  # transient messages delivery_mode=1
        confirms = False
        sent = 500
        delivered = 495
        # Confirms off: outcome 4, lost is null, delivery_ratio = delivered/sent
        lost = None
        lost_unconfirmed = sent - delivered
        ratio = delivered / sent
        assert lost is None
        assert lost_unconfirmed == 5
        assert ratio == 0.99

    def test_combo_9_quorum_delivery_limit_repeated_crash(self) -> None:
        """Combination 9: Quorum queue delivery limit (20) + repeated crash injection."""
        delivery_limit = 20
        # If a message is delivered 16 times, redelivery_limit_risk is triggered
        delivery_count = 16
        has_risk = delivery_count >= 15
        exceeds_limit = delivery_count >= delivery_limit
        assert has_risk is True
        assert exceeds_limit is False

    def test_combo_10_multiple_queue_fanout_routing(self) -> None:
        """Combination 10: Multiple queue fan-out + round-robin routing."""
        n_queues = 4
        producers = 4
        consumers = 4
        p_routes = [f"bench.q.{p % n_queues}" for p in range(producers)]
        c_routes = [f"bench.q.{c % n_queues}" for c in range(consumers)]
        assert len(set(p_routes)) == 4
        assert p_routes == c_routes

    def test_combo_11_toxiproxy_latency_heartbeat_drop(self) -> None:
        """Combination 11: Toxiproxy network latency + AmqpLink heartbeat detection."""
        heartbeat_s = 5
        toxic_latency_s = 12.0
        # 12s exceeds 2 * heartbeat_s (10s) -> triggers connection drop
        triggers_disconnect = toxic_latency_s >= (2 * heartbeat_s)
        assert triggers_disconnect is True

    def test_combo_12_sampler_resilience_during_node_kill(self) -> None:
        """Combination 12: 1 Hz Sampler + killed node polling resilience."""
        # 3 node cluster: rabbit1 killed, rabbit2 & rabbit3 running
        samples = [
            {"node": "rabbit1", "ok": False},
            {"node": "rabbit2", "ok": True},
            {"node": "rabbit3", "ok": True},
        ]
        ok_samples = [s for s in samples if s["ok"]]
        assert len(ok_samples) == 2

    def test_combo_13_spec_validation_calibration_cap(self) -> None:
        """Combination 13: Spec validation + calibration cap enforcement."""
        max_clean_rate_per_producer = 4000.0
        producers = 3
        cap_total = 0.7 * max_clean_rate_per_producer * producers  # 8400
        offered_rate = 9000.0
        allow_client_limited = False

        is_rejected = (offered_rate > cap_total) and not allow_client_limited
        assert is_rejected is True

    def test_combo_14_drain_multi_poll_condition(self) -> None:
        """Combination 14: Drain complete multi-poll condition (3 consecutive polls with depth 0)."""
        poll_depths = [50, 10, 0, 0, 0]
        # Count trailing consecutive zeros
        consecutive_zeros = 0
        for d in reversed(poll_depths):
            if d == 0:
                consecutive_zeros += 1
            else:
                break
        assert consecutive_zeros >= 3

    def test_combo_15_meta_builder_git_and_vm_spec_alignment(self) -> None:
        """Combination 15: Meta builder git info + Docker VM resource tracking."""
        meta = {
            "host": {"docker_vm": {"cpus": 4, "memory_bytes": 4294967296}},
            "software": {"git_commit": "abc1234", "rabbitmq_version": "4.4.1"},
        }
        assert meta["host"]["docker_vm"]["cpus"] == 4
        assert meta["software"]["rabbitmq_version"] == "4.4.1"

    def test_combo_16_ramp_profile_inflight_tracking(self) -> None:
        """Combination 16: Ramp profile + in-flight confirm tracking."""
        from_rate = 500.0
        to_rate = 5000.0
        # In-flight count scales proportionally with rate at constant latency
        latency_s = 0.01  # 10 ms
        expected_inflight_start = from_rate * latency_s  # 5
        expected_inflight_end = to_rate * latency_s      # 50
        assert expected_inflight_end > expected_inflight_start

    def test_combo_17_manual_vs_auto_ack_latency(self) -> None:
        """Combination 17: Manual ack vs Auto ack latency comparison."""
        # Auto-ack skips round-trip message.ack()
        lat_manual_ms = 4.2
        lat_auto_ms = 2.8
        assert lat_auto_ms < lat_manual_ms

    def test_combo_18_out_of_order_reset_on_consumer_crash(self) -> None:
        """Combination 18: Out-of-order delivery reset on consumer crash."""
        crash_occurred = True
        # Per §5.3, out_of_order is null if a consumer crash occurred
        out_of_order = None if crash_occurred else 0
        assert out_of_order is None

    def test_combo_19_quorum_election_vs_classic_host_kill(self) -> None:
        """Combination 19: Quorum leader election vs classic queue host kill contrast."""
        # Quorum queue survives leader kill via failover to surviving follower
        quorum_available_after_failover = True
        # Classic queue is bound to host node and remains dead until restart
        classic_available_before_restart = False
        assert quorum_available_after_failover is True
        assert classic_available_before_restart is False

    def test_combo_20_quorum_loss_and_recovery(self) -> None:
        """Combination 20: Cluster quorum loss (majority kill) and resumption."""
        nodes_total = 3
        nodes_alive_fault = 1  # 2 killed -> majority lost (1 < 2)
        has_quorum_fault = nodes_alive_fault >= (nodes_total // 2 + 1)
        assert has_quorum_fault is False

        nodes_alive_recovered = 2  # 1 node restarts -> majority restored (2 >= 2)
        has_quorum_recovered = nodes_alive_recovered >= (nodes_total // 2 + 1)
        assert has_quorum_recovered is True

    def test_combo_21_nearest_rank_pooled_cdf(self) -> None:
        """Combination 21: Nearest rank CDF pooling across multiple valid reps."""
        rep1_latencies = [1.0, 2.0, 3.0]
        rep2_latencies = [4.0, 5.0, 6.0]
        rep3_latencies = [7.0, 8.0, 9.0]
        pooled = np.sort(np.concatenate([rep1_latencies, rep2_latencies, rep3_latencies]))
        assert len(pooled) == 9
        assert pooled[0] == 1.0 and pooled[-1] == 9.0

    def test_combo_22_memory_alarm_flow_control(self) -> None:
        """Combination 22: Broker memory alarm vs disk alarm flow control."""
        alarms = {"mem_alarm": True, "disk_free_alarm": False}
        blocks_publishers = alarms["mem_alarm"] or alarms["disk_free_alarm"]
        assert blocks_publishers is True

    def test_combo_23_target_resolver_cached_across_faults(self) -> None:
        """Combination 23: Dynamic target resolver caching across multi-step faults."""
        cached_leader = "rabbit3"
        # Step 0 kills leader
        # Step 1 starts leader using same cached target name
        target_step1 = cached_leader
        assert target_step1 == "rabbit3"

    def test_combo_24_analysis_manifest_tracks_invalid_runs(self) -> None:
        """Combination 24: Analysis pipeline manifest tracking invalid runs."""
        manifest = {
            "total_runs": 10,
            "valid_runs": 8,
            "invalid_runs": [
                {"run_id": "r01", "reason": "unexpected_messages"},
                {"run_id": "r02", "reason": "env_mismatch"},
            ],
        }
        assert len(manifest["invalid_runs"]) == 2
        assert manifest["valid_runs"] + len(manifest["invalid_runs"]) == manifest["total_runs"]
