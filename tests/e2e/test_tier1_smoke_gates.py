"""Tier 1 E2E tests for Feature 20: Smoke Gate Requirements Validation."""

from __future__ import annotations

import pytest

from rmqbench.metrics.flags import run_flags
from rmqbench.metrics.latency import latency_stats
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.metrics.throughput import steady_throughput
from rmqbench.spec import load_spec
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    SyntheticRunBuilder,
)

pytestmark = pytest.mark.e2e


def test_smoke_single_spec_conformance_rates() -> None:
    """Feature 20: smoke_single.yaml specifies 500 msg/s per §7.2."""
    spec = load_spec("experiments/smoke_single.yaml")
    assert spec.workload.rate_total == 500.0
    assert spec.workload.producers == 1
    assert spec.workload.consumers == 1


def test_smoke_single_spec_conformance_phases() -> None:
    """Feature 20: smoke_single.yaml timing matches §7.2 (warmup 3s, duration 10s, drain 30s)."""
    spec = load_spec("experiments/smoke_single.yaml")
    assert spec.phases.warmup_s == 3.0
    assert spec.phases.duration_s == 10.0
    assert spec.phases.drain_timeout_s == 30.0


def test_smoke_single_spec_conformance_confirms() -> None:
    """Feature 20: smoke_single.yaml requires publisher confirms and persistent delivery."""
    spec = load_spec("experiments/smoke_single.yaml")
    assert spec.workload.confirms is True
    assert spec.workload.persistent is True
    assert spec.workload.ack == "manual"
    assert spec.workload.prefetch == 100


def test_smoke_cluster3_spec_conformance_rates() -> None:
    """Feature 20: smoke_cluster3.yaml specifies 2 producers/consumers at 500 msg/s."""
    spec = load_spec("experiments/smoke_cluster3.yaml")
    assert spec.workload.producers == 2
    assert spec.workload.consumers == 2
    assert spec.workload.rate_total == 500.0


def test_smoke_cluster3_spec_conformance_fault() -> None:
    """Feature 20: smoke_cluster3.yaml defines kill home at 0s and start home at 10s."""
    spec = load_spec("experiments/smoke_cluster3.yaml")
    assert spec.fault is not None
    assert len(spec.fault.steps) == 2
    s1, s2 = spec.fault.steps
    assert s1.at_s == 0.0 and s1.action == "kill" and s1.target == "home"
    assert s2.at_s == 10.0 and s2.action == "start" and s2.target == "home"


def test_smoke_single_synthetic_gate_pass() -> None:
    """Feature 20: Healthy smoke gate run passes all §7.2 criteria."""
    builder = SyntheticRunBuilder("smoke_single__c1__r01")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="complete")
    t0 = builder.meta["t_marks"]["t0_ns"]

    # 13 seconds (3s warmup + 10s duration) at 500 msg/s = 6500 messages
    total_msgs = 500 * 13
    for seq in range(total_msgs):
        sec = seq / 500.0
        t_send = t0 + int(sec * 1e9)
        t_recv = t_send + 10_000_000  # 10ms latency
        builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_recv + 1_000_000, outcome=OUTCOME_ACKED)
        builder.add_deliv_row(seq=seq, t_send_ns=t_send, t_recv_ns=t_recv)

    for sec in range(13):
        builder.add_queue_sample(t_ns=t0 + int(sec * 1e9), messages_ready=0.0)

    run_data = builder.build()
    rel = account(run_data)
    tp = steady_throughput(run_data)
    lat = latency_stats(run_data)

    assert rel["lost"] == 0
    assert rel["duplicates"] == 0
    assert rel["unexpected"] == 0
    assert 490.0 <= tp["consumed_mean"] <= 510.0
    assert lat["p99"] is not None and lat["p99"] < 250.0


def test_smoke_gate_fails_on_message_loss() -> None:
    """Feature 20: Smoke gate detects and fails when lost messages > 0."""
    builder = SyntheticRunBuilder("smoke_single_loss")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="complete")
    t0 = builder.meta["t_marks"]["t0_ns"]

    # Publish 10 messages, deliver 9
    for seq in range(10):
        t_send = t0 + seq * 2_000_000
        builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 1_000_000, outcome=OUTCOME_ACKED)
        if seq < 9:
            builder.add_deliv_row(seq=seq, t_send_ns=t_send, t_recv_ns=t_send + 500_000)

    run_data = builder.build()
    rel = account(run_data)
    assert rel["lost"] == 1
    assert rel["delivery_ratio"] < 1.0


def test_smoke_gate_fails_on_duplicate_messages() -> None:
    """Feature 20: Smoke gate detects duplicate deliveries."""
    builder = SyntheticRunBuilder("smoke_single_dups")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="complete")
    t0 = builder.meta["t_marks"]["t0_ns"]

    builder.add_pub_row(seq=0, t_send_ns=t0, t_confirm_ns=t0 + 1_000_000, outcome=OUTCOME_ACKED)
    builder.add_deliv_row(seq=0, t_send_ns=t0, t_recv_ns=t0 + 200_000, redelivered=False)
    builder.add_deliv_row(seq=0, t_send_ns=t0, t_recv_ns=t0 + 400_000, redelivered=True)

    run_data = builder.build()
    rel = account(run_data)
    assert rel["duplicates"] == 1


def test_smoke_gate_fails_on_drain_timeout() -> None:
    """Feature 20: Smoke gate flags incomplete drain when drain_status is timeout."""
    builder = SyntheticRunBuilder("smoke_single_timeout")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="timeout")
    run_data = builder.build()

    flags = run_flags(run_data)
    assert "drain_incomplete" in flags


def test_smoke_gate_fails_on_rate_deviation() -> None:
    """Feature 20: Smoke gate detects consumed rate outside [490, 510] msg/s window."""
    builder = SyntheticRunBuilder("smoke_single_low_rate")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="complete")
    t0 = builder.meta["t_marks"]["t0_ns"]

    # Only 400 msg/s delivered during measured window
    for seq in range(4000):
        sec = 3.0 + seq / 400.0
        t_send = t0 + int(sec * 1e9)
        builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 1_000_000, outcome=OUTCOME_ACKED)
        builder.add_deliv_row(seq=seq, t_send_ns=t_send, t_recv_ns=t_send + 200_000)

    run_data = builder.build()
    tp = steady_throughput(run_data)
    assert tp["consumed_mean"] < 490.0


def test_smoke_gate_fails_on_excessive_latency() -> None:
    """Feature 20: Smoke gate detects p99 latency exceeding 250 ms."""
    builder = SyntheticRunBuilder("smoke_single_high_lat")
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=10.0, drain_status="complete")
    t0 = builder.meta["t_marks"]["t0_ns"]

    for seq in range(200):
        t_send = t0 + int(3.0 * 1e9) + seq * 10_000_000
        # 300 ms latency
        t_recv = t_send + 300_000_000
        builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_recv + 1_000_000, outcome=OUTCOME_ACKED)
        builder.add_deliv_row(seq=seq, t_send_ns=t_send, t_recv_ns=t_recv)

    run_data = builder.build()
    lat = latency_stats(run_data)
    assert lat["p99"] is not None and lat["p99"] >= 250.0


def test_smoke_cluster_synthetic_gate_pass() -> None:
    """Feature 20: Cluster failover smoke gate verifies zero loss and recovery resumption."""
    builder = SyntheticRunBuilder("smoke_cluster3__c1__r01")
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(11.0 * 1e9)
    builder.set_workload(rate_total=500.0, warmup_s=3.0, duration_s=28.0, drain_status="complete")
    builder.meta["t_marks"]["t_fault_ns"] = t_f_ns
    builder.add_event(t_ns=t_f_ns, event="t_fault")

    # Seamless traffic with temporary confirm stall from 11s to 15s
    seq = 0
    for s in range(30):
        for i in range(100):
            t_send = t0 + int((s + i / 100.0) * 1e9)
            if 11 <= s < 15:
                # Confirms delayed until restart at 15.2s
                t_conf = t0 + int(15.2 * 1e9) + i * 1_000_000
            else:
                t_conf = t_send + 5_000_000
            builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_conf, outcome=OUTCOME_ACKED)
            builder.add_deliv_row(seq=seq, t_send_ns=t_send, t_recv_ns=t_conf + 1_000_000)
            seq += 1

    run_data = builder.build()
    rel = account(run_data)
    rec = compute_recovery(run_data)

    assert rel["lost"] == 0
    assert rel["unexpected"] == 0
    assert rec is not None
    assert rec["never_resumed"] is False
