"""Unit tests for throughput metrics and sustainability rules (T1-T9) per §7.1."""

import numpy as np
import pandas as pd
import pytest
from rmqbench.metrics.throughput import (
    bin_rates,
    is_config_sustainable,
    is_sustainable,
    peak_sustainable,
    steady_throughput,
)
from rmqbench.spec import SustainSpec
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder


def test_t1_first_vs_repeat_deliveries(run_builder: SyntheticRunBuilder):
    """T1: 100 first deliveries/s for 80 s, warmup_s=15, duration_s=60.

    consumed_mean = 100.0. Repeat deliveries do not change consumed_mean but do change consumed_all.
    """
    t0 = 1_000_000_000_000
    warmup_s = 15.0
    duration_s = 60.0
    total_s = 80.0
    rate = 100

    run_builder.set_workload(
        rate_total=float(rate),
        warmup_s=warmup_s,
        duration_s=duration_s,
    )

    # 100 first deliveries per second for 80 seconds
    seq = 0
    for sec in range(int(total_s)):
        for i in range(rate):
            t_send = t0 + int((sec + (i / rate)) * 1e9)
            t_recv = t_send + 5_000_000  # 5ms latency
            run_builder.add_pub_row(
                seq=seq,
                producer_id=0,
                t_intended_ns=t_send,
                t_send_ns=t_send,
                t_confirm_ns=t_recv + 1_000_000,
                outcome=1,
            )
            run_builder.add_deliv_row(
                seq=seq,
                producer_id=0,
                consumer_id=0,
                t_send_ns=t_send,
                t_recv_ns=t_recv,
                redelivered=False,
            )
            # Add some repeat deliveries in the measured window
            if 20 <= sec < 40 and i < 10:
                run_builder.add_deliv_row(
                    seq=seq,
                    producer_id=0,
                    consumer_id=0,
                    t_send_ns=t_send,
                    t_recv_ns=t_recv + 2_000_000,
                    redelivered=True,
                )
            seq += 1

    run_data = run_builder.build()
    rates_df = bin_rates(run_data)
    throughput = steady_throughput(run_data)

    # consumed_mean counts only first deliveries over window [15, 75)
    assert throughput["consumed_mean"] == pytest.approx(100.0, rel=1e-2)

    # In bins 20..39, consumed_all should exceed consumed by 10 msg/s
    b25 = rates_df.loc[25]
    assert b25["consumed"] == pytest.approx(100.0)
    assert b25["consumed_all"] == pytest.approx(110.0)


def make_sustainability_run(
    offered: float = 1000.0,
    consumed: float = 1000.0,
    depth_start: float = 0.0,
    depth_end: float = 0.0,
    p99_ms: float = 50.0,
    errors: int = 0,
    total_sent: int = 60_000,
) -> SyntheticRunBuilder:
    """Helper to build a run for sustainability evaluation."""
    builder = SyntheticRunBuilder()
    builder.set_workload(rate_total=offered, warmup_s=0.0, duration_s=60.0)
    t0 = builder.meta["t_marks"]["t0_ns"]

    # Queue samples for depth check: first 3s and last 3s
    for sec in range(60):
        t_sample = t0 + int(sec * 1e9)
        if sec < 3:
            depth = depth_start
        elif sec >= 57:
            depth = depth_end
        else:
            depth = (depth_start + depth_end) / 2.0
        builder.add_queue_sample(t_ns=t_sample, messages_ready=depth, messages_unacked=0.0)

    # Add pub/deliv to reflect offered and consumed rates over 60s
    n_sent = total_sent
    n_consumed = int(consumed * 60.0)
    for seq in range(n_sent):
        sec = (seq / n_sent) * 60.0
        t_send = t0 + int(sec * 1e9)
        is_error = seq < errors
        outcome = 2 if is_error else 1  # 2 = NACKED error
        builder.add_pub_row(
            seq=seq,
            t_send_ns=t_send,
            t_confirm_ns=t_send + int(p99_ms * 1e6),
            outcome=outcome,
        )
        if seq < n_consumed and not is_error:
            builder.add_deliv_row(
                seq=seq,
                t_send_ns=t_send,
                t_recv_ns=t_send + int(p99_ms * 1e6),
            )
    return builder


def test_t2_under_consumed_not_sustainable():
    """T2: offered 1000, consumed 940 -> run not sustainable (< 0.95)."""
    builder = make_sustainability_run(offered=1000.0, consumed=940.0)
    run_data = builder.build()
    s = SustainSpec()
    sustainable, details = is_sustainable(run_data, s)
    assert not sustainable, f"Expected not sustainable when consumed ratio < 0.95: {details}"


def test_t3_healthy_run_is_sustainable():
    """T3: offered 1000, consumed 960, depth flat, p99 100 ms, no errors -> sustainable."""
    builder = make_sustainability_run(
        offered=1000.0,
        consumed=960.0,
        depth_start=10.0,
        depth_end=10.0,
        p99_ms=100.0,
        errors=0,
    )
    run_data = builder.build()
    sustainable, details = is_sustainable(run_data, SustainSpec())
    assert sustainable, f"Expected sustainable run: {details}"


def test_t4_excessive_depth_growth_not_sustainable():
    """T4: as T3 but depth grows by 1500 over 60-s window (allowed 1200: 0.02 * 1000 * 60) -> not sustainable."""
    builder = make_sustainability_run(
        offered=1000.0,
        consumed=960.0,
        depth_start=0.0,
        depth_end=1500.0,  # 1500 > 1200 allowed
        p99_ms=100.0,
        errors=0,
    )
    run_data = builder.build()
    sustainable, details = is_sustainable(run_data, SustainSpec())
    assert not sustainable, f"Expected not sustainable when depth growth > 1200: {details}"


def test_t5_high_error_rate_not_sustainable():
    """T5: as T3 but 0.2 % errors (allowed 0.1 % = 0.001) -> not sustainable."""
    # 0.2% of 60000 = 120 errors
    builder = make_sustainability_run(
        offered=1000.0,
        consumed=960.0,
        depth_start=0.0,
        depth_end=0.0,
        p99_ms=100.0,
        errors=120,
        total_sent=60_000,
    )
    run_data = builder.build()
    sustainable, details = is_sustainable(run_data, SustainSpec())
    assert not sustainable, f"Expected not sustainable when error ratio > 0.001: {details}"


def test_t6_config_sustainability_majority_rule():
    """T6: per-rep sustainability [T,T,F] -> config sustainable.

    [T,T,F,F] -> not sustainable (0.5 is not > 0.5).
    [T,F,F,F,F] -> not sustainable.
    """
    assert is_config_sustainable([True, True, False]) is True
    assert is_config_sustainable([True, True, False, False]) is False
    assert is_config_sustainable([True, False, False, False, False]) is False


def test_t7_peak_sustainable_knee_found():
    """T7: series rates [500, 1000, 2000, 4000], config-sustainable [T, T, T, F] -> peak=2000, first_failing=4000, knee_found=True."""
    df = pd.DataFrame({
        "experiment": ["e2"] * 4,
        "series_label": ["classic-single"] * 4,
        "rate_total_target": [500.0, 1000.0, 2000.0, 4000.0],
        "sustainable_config": [True, True, True, False],
    })
    res = peak_sustainable(df, SustainSpec())
    row = res.iloc[0]
    assert row["peak_sustainable"] == 2000.0
    assert row["first_failing_rate"] == 4000.0
    assert bool(row["knee_found"]) is True


def test_t8_peak_sustainable_early_failure_scan_stops():
    """T8: [T, F, T, F] -> peak=500 (scan stops at first failure)."""
    df = pd.DataFrame({
        "experiment": ["e2"] * 4,
        "series_label": ["classic-single"] * 4,
        "rate_total_target": [500.0, 1000.0, 2000.0, 4000.0],
        "sustainable_config": [True, False, True, False],
    })
    res = peak_sustainable(df, SustainSpec())
    row = res.iloc[0]
    assert row["peak_sustainable"] == 500.0
    assert row["first_failing_rate"] == 1000.0


def test_t9_peak_sustainable_all_pass_and_all_fail():
    """T9: [T, T, T, T] -> peak=4000, knee_found=False. [F, T, T, T] -> peak=None."""
    # All sustainable
    df_all_pass = pd.DataFrame({
        "experiment": ["e2"] * 4,
        "series_label": ["classic-single"] * 4,
        "rate_total_target": [500.0, 1000.0, 2000.0, 4000.0],
        "sustainable_config": [True, True, True, True],
    })
    res_pass = peak_sustainable(df_all_pass, SustainSpec())
    row_pass = res_pass.iloc[0]
    assert row_pass["peak_sustainable"] == 4000.0
    assert bool(row_pass["knee_found"]) is False

    # Lowest rate fails
    df_first_fail = pd.DataFrame({
        "experiment": ["e2"] * 4,
        "series_label": ["classic-single"] * 4,
        "rate_total_target": [500.0, 1000.0, 2000.0, 4000.0],
        "sustainable_config": [False, True, True, True],
    })
    res_fail = peak_sustainable(df_first_fail, SustainSpec())
    row_fail = res_fail.iloc[0]
    assert pd.isna(row_fail["peak_sustainable"]) or row_fail["peak_sustainable"] is None
