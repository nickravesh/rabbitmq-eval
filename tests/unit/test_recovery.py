"""Unit tests for fault recovery accounting and R1-R4 metrics (C1-C6) per §7.1."""

import pandas as pd
import pytest
from rmqbench.metrics.recovery import compute_recovery
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_UNKNOWN,
    SyntheticRunBuilder,
)


def test_c1_canonical_fault_recovery_sequence(run_builder: SyntheticRunBuilder):
    """C1: Canonical fault timeline per §7.1 table.

    consumed 100/s until t_f = 45; 0 during 45–52; 200/s during 52–57; 100/s afterwards;
    producers stop at 105; confirms: last at 45.0, first after at 51.5 (sent at 45.0-45.2 UNKNOWN);
    connection_lost at 45.2; depth 0 until 45, 700 at 52, falling 140/s to 0 at 57.
    Expected:
    outage_start = 45.0, outage_s = 6.5, t_publish_resumed_s = 6.5,
    consume_stall_s = 7, t_consume_resumed_s = 7, t_recovered_s = 7, t_drained_s = 12.
    """
    t0 = 1_000_000_000_000
    t_f_s = 45.0
    t_f_ns = t0 + int(t_f_s * 1e9)
    t_stop_s = 105.0
    t_stop_ns = t0 + int(t_stop_s * 1e9)

    run_builder.set_workload(rate_total=100.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns
    run_builder.meta["t_marks"]["producers_stop_ns"] = t_stop_ns
    run_builder.meta["spec"]["fault"] = {
        "trigger": "auto",
        "steps": [{"at_s": 0.0, "action": "kill", "target": "rabbit1"}],
    }

    # Events
    run_builder.add_event(t_ns=t_f_ns, event="t_fault", src="orchestrator")
    run_builder.add_event(t_ns=t0 + int(45.2 * 1e9), event="connection_lost", src="link")

    # Publishes & Confirms:
    # 0..45s: 100/s published and confirmed
    seq = 0
    for s in range(45):
        for i in range(100):
            t_send = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 10_000_000, outcome=OUTCOME_ACKED)
            seq += 1

    # At 45.0 - 45.2: UNKNOWN outcomes
    for i in range(20):
        t_send = t0 + int((45.0 + i * 0.01) * 1e9)
        run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=0, outcome=OUTCOME_UNKNOWN)
        seq += 1

    # 45.2 - 51.5: No confirms (outage)
    # First confirm after stall is at 51.5s
    t_first_ack = t0 + int(51.5 * 1e9)
    run_builder.add_pub_row(seq=seq, t_send_ns=t_first_ack - 10_000_000, t_confirm_ns=t_first_ack, outcome=OUTCOME_ACKED)
    seq += 1

    # 52s..105s: Confirms continue normally
    for s in range(52, 105):
        for i in range(100):
            t_send = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_pub_row(seq=seq, t_send_ns=t_send, t_confirm_ns=t_send + 10_000_000, outcome=OUTCOME_ACKED)
            seq += 1

    # Deliveries:
    # 0..45s: 100/s
    deliv_seq = 0
    for s in range(45):
        for i in range(100):
            t_recv = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_deliv_row(seq=deliv_seq, t_recv_ns=t_recv)
            deliv_seq += 1

    # 45..52s: 0 deliveries (stall of 7s)
    # 52..57s: 200/s (catchup)
    for s in range(52, 57):
        for i in range(200):
            t_recv = t0 + int((s + i / 200.0) * 1e9)
            run_builder.add_deliv_row(seq=deliv_seq, t_recv_ns=t_recv)
            deliv_seq += 1

    # 57..105s: 100/s
    for s in range(57, 105):
        for i in range(100):
            t_recv = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_deliv_row(seq=deliv_seq, t_recv_ns=t_recv)
            deliv_seq += 1

    # Queue depth samples:
    # 0..45: 0
    for s in range(45):
        run_builder.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)
    # 45..52: growing to 700 at 52
    for s in range(45, 53):
        ready = (s - 45) * 100.0
        run_builder.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=ready)
    # 52..57: falling 140/s from 700 to 0 at 57
    for s in range(53, 58):
        ready = max(0.0, 700.0 - (s - 52) * 140.0)
        run_builder.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=ready)
    # 58..110: 0
    for s in range(58, 110):
        run_builder.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None

    # Assert all expected values
    assert rec["outage_start"] == pytest.approx(45.0, abs=0.1)
    assert rec["outage_s"] == pytest.approx(6.5, abs=0.1)
    assert rec["t_publish_resumed_s"] == pytest.approx(6.5, abs=0.1)
    assert rec["consume_stall_s"] == pytest.approx(7.0, abs=0.1)
    assert rec["t_consume_resumed_s"] == pytest.approx(7.0, abs=0.1)
    assert rec["t_recovered_s"] == pytest.approx(7.0, abs=0.1)
    assert rec["t_drained_s"] == pytest.approx(12.0, abs=0.1)


def test_c2_continuous_traffic_fault_invisible(run_builder: SyntheticRunBuilder):
    """C2: continuous confirms/deliveries across the fault, no failure events.

    fault_invisible = true, outage_s = 0, no_dip = true, t_recovered_s = 0, no_backlog = true.
    """
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(45.0 * 1e9)
    run_builder.set_workload(rate_total=100.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns

    # Seamless traffic: 100 msgs every second from 0 to 100s
    for s in range(100):
        for i in range(100):
            t_pt = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_pub_row(seq=s * 100 + i, t_send_ns=t_pt, t_confirm_ns=t_pt + 1_000_000, outcome=OUTCOME_ACKED)
            run_builder.add_deliv_row(seq=s * 100 + i, t_recv_ns=t_pt + 1_000_000)
        run_builder.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None

    assert rec["fault_invisible"] is True
    assert rec["outage_s"] == 0.0
    assert rec["no_dip"] is True
    assert rec["t_recovered_s"] == 0.0
    assert rec["no_backlog"] is True


def test_c3_never_resumes_censored_outage(run_builder: SyntheticRunBuilder):
    """C3: confirms stop at 45 until the end (producers stop at 105).

    never_resumed = true, outage_s = null, outage_censored_s = t_stop - 45 = 60.
    """
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(45.0 * 1e9)
    t_stop_ns = t0 + int(105.0 * 1e9)
    run_builder.set_workload(rate_total=100.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns
    run_builder.meta["t_marks"]["producers_stop_ns"] = t_stop_ns

    run_builder.add_event(t_ns=t_f_ns, event="t_fault")
    run_builder.add_event(t_ns=t_f_ns, event="connection_lost")

    # Confirms up to 45s only
    for s in range(45):
        for i in range(100):
            t_pt = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_pub_row(seq=s * 100 + i, t_send_ns=t_pt, t_confirm_ns=t_pt + 1_000_000, outcome=OUTCOME_ACKED)

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None

    assert rec["never_resumed"] is True
    assert rec["outage_s"] is None or pd.isna(rec["outage_s"])
    assert rec["outage_censored_s"] == pytest.approx(60.0, abs=0.5)


def test_c4_sub_threshold_gap_ignored(run_builder: SyntheticRunBuilder):
    """C4: pre-fault gaps 1 ms (so G = 0.5 s); a 0.3-s gap after the fault, no failure events -> fault_invisible = true."""
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(45.0 * 1e9)
    run_builder.set_workload(rate_total=1000.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns

    # Inter-confirm gaps 1 ms (1000 msgs/s)
    # A single 0.3s gap right after fault (at 45.0s to 45.3s)
    # Since G = max(0.5s, 20 * 0.001s) = 0.5s, a 0.3s gap is < G and must be ignored!
    seq = 0
    t_curr = t0
    while t_curr < t0 + int(90.0 * 1e9):
        # Insert 0.3s gap right at 45.0s
        if t_curr >= t_f_ns and t_curr < t_f_ns + int(0.3 * 1e9):
            t_curr = t_f_ns + int(0.3 * 1e9)
            continue
        run_builder.add_pub_row(seq=seq, t_send_ns=t_curr, t_confirm_ns=t_curr + 500_000, outcome=OUTCOME_ACKED)
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_curr + 500_000)
        seq += 1
        t_curr += 1_000_000  # 1 ms step

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None
    assert rec["fault_invisible"] is True


def test_c5_scaled_threshold_gap_ignored(run_builder: SyntheticRunBuilder):
    """C5: pre-fault median gap 50 ms (G = 1.0 s); a 0.8-s gap -> ignored (fault_invisible = true)."""
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(45.0 * 1e9)
    run_builder.set_workload(rate_total=20.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns

    # Inter-confirm gaps 50 ms (20 msgs/s)
    # G = max(0.5, 20 * 0.05) = 1.0 s
    # A 0.8 s gap after fault is < G (1.0 s), so it must be ignored
    seq = 0
    t_curr = t0
    while t_curr < t0 + int(90.0 * 1e9):
        if t_curr >= t_f_ns and t_curr < t_f_ns + int(0.8 * 1e9):
            t_curr = t_f_ns + int(0.8 * 1e9)
            continue
        run_builder.add_pub_row(seq=seq, t_send_ns=t_curr, t_confirm_ns=t_curr + 5_000_000, outcome=OUTCOME_ACKED)
        run_builder.add_deliv_row(seq=seq, t_recv_ns=t_curr + 5_000_000)
        seq += 1
        t_curr += 50_000_000  # 50 ms step

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None
    assert rec["fault_invisible"] is True


def test_c6_throughput_never_recovers(run_builder: SyntheticRunBuilder):
    """C6: consumed never recovers to 0.9 * B before t_stop -> never_recovered = true, t_recovered_s = null."""
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(45.0 * 1e9)
    t_stop_ns = t0 + int(105.0 * 1e9)
    run_builder.set_workload(rate_total=100.0, warmup_s=5.0, duration_s=100.0)
    run_builder.meta["t_marks"]["t_fault_ns"] = t_f_ns
    run_builder.meta["t_marks"]["producers_stop_ns"] = t_stop_ns

    # Before fault: 100 msg/s (so B = 100)
    for s in range(45):
        for i in range(100):
            t_pt = t0 + int((s + i / 100.0) * 1e9)
            run_builder.add_pub_row(seq=s * 100 + i, t_send_ns=t_pt, t_confirm_ns=t_pt + 1_000_000, outcome=OUTCOME_ACKED)
            run_builder.add_deliv_row(seq=s * 100 + i, t_recv_ns=t_pt + 1_000_000)

    # After fault: drops to 50 msg/s (< 0.9 * 100 = 90) and stays at 50 msg/s until t_stop
    for s in range(45, 105):
        for i in range(50):
            t_pt = t0 + int((s + i / 50.0) * 1e9)
            run_builder.add_pub_row(seq=4500 + (s - 45) * 50 + i, t_send_ns=t_pt, t_confirm_ns=t_pt + 1_000_000, outcome=OUTCOME_ACKED)
            run_builder.add_deliv_row(seq=4500 + (s - 45) * 50 + i, t_recv_ns=t_pt + 1_000_000)

    run_data = run_builder.build()
    rec = compute_recovery(run_data)
    assert rec is not None
    assert rec["never_recovered"] is True
    assert rec["t_recovered_s"] is None or pd.isna(rec["t_recovered_s"])
