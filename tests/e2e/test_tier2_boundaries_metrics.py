"""Tier 2 Boundary Value Analysis (BVA) for Metrics: Latency, Throughput, Flags, and Recovery."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.latency import latency_stats, percentile_nearest_rank
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.metrics.throughput import is_config_sustainable, is_sustainable, peak_sustainable
from rmqbench.spec import SustainSpec
from tests.fixtures.synthetic_run_builder import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    SyntheticRunBuilder,
)

pytestmark = pytest.mark.e2e


def test_bva_nearest_rank_p99_99_samples_none() -> None:
    """BVA: Nearest rank p99 requires N >= 100; N = 99 returns None per §5.2."""
    vals = np.linspace(1.0, 100.0, 99)
    assert percentile_nearest_rank(vals, 99.0) is None


def test_bva_nearest_rank_p99_100_samples_valid() -> None:
    """BVA: Nearest rank p99 with N = 100 returns value at index 99 (exact boundary)."""
    vals = np.linspace(1.0, 100.0, 100)
    p99 = percentile_nearest_rank(vals, 99.0)
    assert p99 is not None
    assert p99 == pytest.approx(vals[98])


def test_bva_nearest_rank_p99_101_samples() -> None:
    """BVA: Nearest rank p99 with N = 101 returns value at ceil(0.99*101) = 100."""
    vals = np.linspace(1.0, 100.0, 101)
    p99 = percentile_nearest_rank(vals, 99.0)
    assert p99 is not None
    assert p99 == pytest.approx(vals[99])


def test_bva_nearest_rank_p999_999_samples_none() -> None:
    """BVA: Nearest rank p99.9 requires N >= 1000; N = 999 returns None."""
    vals = np.linspace(1.0, 100.0, 999)
    assert percentile_nearest_rank(vals, 99.9) is None


def test_bva_nearest_rank_p999_1000_samples_valid() -> None:
    """BVA: Nearest rank p99.9 with N = 1000 returns value at index 998."""
    vals = np.arange(1.0, 1001.0)
    p999 = percentile_nearest_rank(vals, 99.9)
    assert p999 is not None
    assert p999 == 999.0


def test_bva_nearest_rank_empty_array() -> None:
    """BVA: Empty array returns None across all percentiles."""
    assert percentile_nearest_rank([], 50.0) is None
    assert percentile_nearest_rank([], 99.0) is None


def test_bva_nearest_rank_single_sample_p50() -> None:
    """BVA: Single sample p50 returns that sample."""
    assert percentile_nearest_rank([42.0], 50.0) == 42.0


def test_bva_nearest_rank_two_samples_p50() -> None:
    """BVA: Two samples [10, 20] p50 returns 10.0 (ceil(0.5*2) = 1)."""
    assert percentile_nearest_rank([10.0, 20.0], 50.0) == 10.0


def test_bva_coordinated_omission_zero_lag() -> None:
    """BVA: Zero scheduling lag results in lat_co == lat_e2e."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=1.0)
    t0 = 1_000_000_000_000
    for i in range(100):
        t_send = t0 + i * 1_000_000
        b.add_pub_row(seq=i, t_intended_ns=t_send, t_send_ns=t_send, outcome=OUTCOME_ACKED)
        b.add_deliv_row(seq=i, t_send_ns=t_send, t_recv_ns=t_send + 5_000_000)

    stats = latency_stats(b.build())
    assert stats["co_p99"] == pytest.approx(stats["p99"])


def test_bva_coordinated_omission_positive_lag() -> None:
    """BVA: Positive scheduling lag results in lat_co > lat_e2e."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=1.0)
    t0 = 1_000_000_000_000
    for i in range(100):
        t_intended = t0 + i * 1_000_000
        t_send = t_intended + 5_000_000  # 5ms lag
        b.add_pub_row(seq=i, t_intended_ns=t_intended, t_send_ns=t_send, outcome=OUTCOME_ACKED)
        b.add_deliv_row(seq=i, t_send_ns=t_send, t_recv_ns=t_send + 5_000_000)

    stats = latency_stats(b.build())
    assert stats["co_p99"] > stats["p99"]


def test_bva_sustainability_consumed_ratio_949() -> None:
    """BVA: Consumed ratio 0.949 (< 0.95 threshold) is not sustainable."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for i in range(10000):
        t = t0 + int(i * 1e6)
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        if i < 9490:  # 94.9%
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)
    for s in range(10):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert not sust
    assert details["c1_consumed"] is False


def test_bva_sustainability_consumed_ratio_950() -> None:
    """BVA: Consumed ratio exactly 0.950 meets threshold."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for i in range(10000):
        t = t0 + int(i * 1e6)
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        if i < 9500:  # exactly 95.0%
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)
    for s in range(10):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert sust
    assert details["c1_consumed"] is True


def test_bva_sustainability_consumed_ratio_951() -> None:
    """BVA: Consumed ratio 0.951 meets threshold."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for i in range(10000):
        t = t0 + int(i * 1e6)
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        if i < 9510:  # 95.1%
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)
    for s in range(10):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert sust
    assert details["c1_consumed"] is True


def test_bva_sustainability_depth_growth_exact_boundary() -> None:
    """BVA: Queue depth growth exactly 0.02 * offered * duration is sustainable."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=60.0)
    t0 = b.t0
    for i in range(60000):
        t = t0 + int(i * 1e6)
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        if i < 58000:
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)

    # Allowed depth growth: 0.02 * 1000 * 60 = 1200
    for s in range(60):
        depth = 0.0 if s < 3 else (1200.0 if s >= 57 else 600.0)
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=depth)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert sust
    assert bool(details["c2_depth"]) is True


def test_bva_sustainability_depth_growth_exceeded() -> None:
    """BVA: Queue depth growth exceeding allowed growth fails condition 2."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=60.0)
    t0 = b.t0
    for i in range(60000):
        t = t0 + int(i * 1e6)
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        if i < 58000:
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)

    for s in range(60):
        depth = 0.0 if s < 3 else (1201.0 if s >= 57 else 600.0)
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=depth)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert not sust
    assert bool(details["c2_depth"]) is False


def test_bva_sustainability_p99_latency_1000ms() -> None:
    """BVA: p99 latency exactly 1000.0 ms is sustainable."""
    b = SyntheticRunBuilder()
    # W = [1, 11) s; sends run 0..12 s so every second of W has its deliveries
    b.set_workload(rate_total=100.0, warmup_s=1.0, duration_s=10.0)
    t0 = b.t0
    for i in range(1200):
        t = t0 + i * 10_000_000
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000_000)
    for s in range(12):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert sust
    assert details["c3_p99"] is True


def test_bva_sustainability_p99_latency_1001ms() -> None:
    """BVA: p99 latency 1001.0 ms (> 1000.0 ms) fails condition 3."""
    b = SyntheticRunBuilder()
    # W = [1, 11) s; sends run 0..12 s so every second of W has its deliveries
    b.set_workload(rate_total=100.0, warmup_s=1.0, duration_s=10.0)
    t0 = b.t0
    for i in range(1200):
        t = t0 + i * 10_000_000
        b.add_pub_row(seq=i, t_send_ns=t, outcome=OUTCOME_ACKED)
        b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_001_000_000)
    for s in range(12):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert not sust
    assert details["c3_p99"] is False


def test_bva_sustainability_error_ratio_point_zero_zero_one() -> None:
    """BVA: Error ratio exactly 0.0010 (10/10000) is sustainable."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for i in range(10000):
        t = t0 + int(i * 1e6)
        outcome = OUTCOME_NACKED if i < 10 else OUTCOME_ACKED
        b.add_pub_row(seq=i, t_send_ns=t, outcome=outcome)
        if outcome == OUTCOME_ACKED:
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)
    for s in range(10):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert sust
    assert details["c4_errors"] is True


def test_bva_sustainability_error_ratio_exceeded() -> None:
    """BVA: Error ratio 0.0011 (11/10000) exceeds threshold."""
    b = SyntheticRunBuilder()
    b.set_workload(rate_total=1000.0, warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for i in range(10000):
        t = t0 + int(i * 1e6)
        outcome = OUTCOME_NACKED if i < 11 else OUTCOME_ACKED
        b.add_pub_row(seq=i, t_send_ns=t, outcome=outcome)
        if outcome == OUTCOME_ACKED:
            b.add_deliv_row(seq=i, t_send_ns=t, t_recv_ns=t + 1_000_000)
    for s in range(10):
        b.add_queue_sample(t_ns=t0 + int(s * 1e9), messages_ready=0.0)

    sust, details = is_sustainable(b.build(), SustainSpec())
    assert not sust
    assert details["c4_errors"] is False


def test_bva_config_sustainable_2_of_3() -> None:
    """BVA: 2 of 3 reps sustainable (66.7% > 50%) -> config sustainable."""
    assert is_config_sustainable([True, True, False]) is True


def test_bva_config_sustainable_2_of_4_false() -> None:
    """BVA: 2 of 4 reps sustainable (50.0% not strictly > 50%) -> False."""
    assert is_config_sustainable([True, True, False, False]) is False


def test_bva_config_sustainable_1_of_2_false() -> None:
    """BVA: 1 of 2 reps sustainable (50.0%) -> False."""
    assert is_config_sustainable([True, False]) is False


def test_bva_config_sustainable_3_of_5() -> None:
    """BVA: 3 of 5 reps sustainable (60.0% > 50%) -> True."""
    assert is_config_sustainable([True, True, True, False, False]) is True


def test_bva_flags_cpu_84_9_not_client_limited() -> None:
    """BVA: Producer mean CPU = 84.9% (< 85%) does not flag client_limited."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for s in range(10):
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", cpu_pct=84.9)
    flags = run_flags(b.build())
    assert "client_limited" not in flags


def test_bva_flags_cpu_85_0_client_limited() -> None:
    """BVA: Producer mean CPU = 85.0% (exact boundary) flags client_limited."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=10.0)
    t0 = b.t0
    for s in range(10):
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", cpu_pct=85.0)
    flags = run_flags(b.build())
    assert "client_limited" in flags


def test_bva_flags_pacer_lag_10_pct_bins() -> None:
    """BVA (§5.6): pacer lag >= 50 ms in exactly 10 % of bins (not more than 10 %) does not flag."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=100.0)
    t0 = b.t0
    for s in range(100):
        lag = 60.0 if s < 10 else 1.0
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", pacer_lag_ms_max=lag, inflight=10.0)
    flags = run_flags(b.build())
    assert "client_limited" not in flags


def test_bva_flags_pacer_lag_11_pct_bins() -> None:
    """BVA (§5.6): pacer lag >= 50 ms in 11 % of bins (> 10 %) with low inflight flags client_limited."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=100.0)
    t0 = b.t0
    for s in range(100):
        lag = 60.0 if s < 11 else 1.0
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", pacer_lag_ms_max=lag, inflight=10.0)
    flags = run_flags(b.build())
    assert "client_limited" in flags


def test_bva_flags_pacer_lag_full_inflight_broker_limited() -> None:
    """BVA: Pacer lag with capped inflight (>= 0.9 * max) is broker-limited, not client-limited."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=100.0)
    b.meta["config"]["workload"]["max_inflight"] = 500
    t0 = b.t0
    for s in range(100):
        lag = 60.0 if s < 30 else 1.0
        inflight = 450.0 if s < 30 else 50.0  # 450 == 0.9 * 500
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", pacer_lag_ms_max=lag, inflight=inflight)
    flags = run_flags(b.build())
    assert "client_limited" not in flags


def test_bva_flags_pacer_lag_low_inflight_89_pct() -> None:
    """BVA: Inflight at 89% cap (< 0.9 * max) during lag flags client_limited."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=100.0)
    b.meta["config"]["workload"]["max_inflight"] = 500
    t0 = b.t0
    for s in range(100):
        lag = 60.0 if s < 30 else 1.0
        inflight = 445.0 if s < 30 else 50.0  # 445 < 450
        b.add_worker_stat(t_ns=t0 + int(s * 1e9), role="producer", pacer_lag_ms_max=lag, inflight=inflight)
    flags = run_flags(b.build())
    assert "client_limited" in flags


@pytest.mark.parametrize("hot_bins,expected", [(20, False), (21, True)])
def test_bva_flags_bench_cpu_bins(hot_bins: int, expected: bool) -> None:
    """BVA (§5.6): bench container cpu >= 0.9 x BENCH_CPUS x 100 (270 % at 3 CPUs) in more than 20 % of bins."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=100.0)
    t0 = b.t0
    for s in range(100):
        b.add_container_stat(t_ns=t0 + int((s + 0.5) * 1e9), container="bench", cpu_pct=270.0 if s < hot_bins else 100.0)
    flags = run_flags(b.build())
    assert ("bench_cpu_saturated" in flags) is expected


def test_bva_flags_sampler_gap_5_seconds() -> None:
    """BVA: Sampler inter-sample gap of 5.0 seconds is allowed."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=10.0)
    t0 = 1_000_000_000_000
    b.add_queue_sample(t_ns=t0)
    b.add_queue_sample(t_ns=t0 + int(5.0 * 1e9))
    b.add_queue_sample(t_ns=t0 + int(10.0 * 1e9) - 1)
    flags = run_flags(b.build())
    assert "sampler_gaps" not in flags


def test_bva_flags_sampler_gap_5_point_1_seconds() -> None:
    """BVA: Sampler gap of 5.1 seconds (> 5.0s) triggers sampler_gaps flag."""
    b = SyntheticRunBuilder()
    b.set_workload(warmup_s=0.0, duration_s=10.0)
    t0 = 1_000_000_000_000
    b.add_queue_sample(t_ns=t0)
    b.add_queue_sample(t_ns=t0 + int(5.1 * 1e9))
    flags = run_flags(b.build())
    assert "sampler_gaps" in flags


def test_bva_recovery_run_without_fault_none() -> None:
    """BVA: compute_recovery on clean run without fault returns None."""
    b = SyntheticRunBuilder()
    b.meta["config"].update(fault=None)
    b.meta["timing"].update(t_fault_ns=None)
    rec = compute_recovery(b.build())
    assert rec is None


def test_bva_recovery_sub_threshold_gap_ignored() -> None:
    """BVA: Gap < G is ignored, returning fault_invisible = true."""
    b = SyntheticRunBuilder()
    t0 = 1_000_000_000_000
    t_f_ns = t0 + int(10.0 * 1e9)
    b.set_workload(rate_total=100.0, warmup_s=0.0, duration_s=20.0)
    b.meta["timing"]["t_fault_ns"] = t_f_ns

    # Gap of 0.2s (< 0.5s)
    seq = 0
    t_curr = t0
    while t_curr < t0 + int(20.0 * 1e9):
        if t_curr >= t_f_ns and t_curr < t_f_ns + int(0.2 * 1e9):
            t_curr = t_f_ns + int(0.2 * 1e9)
            continue
        b.add_pub_row(seq=seq, t_send_ns=t_curr, t_confirm_ns=t_curr + 1_000_000, outcome=OUTCOME_ACKED)
        b.add_deliv_row(seq=seq, t_send_ns=t_curr, t_recv_ns=t_curr + 1_000_000)
        seq += 1
        t_curr += 10_000_000  # 10 ms step

    rec = compute_recovery(b.build())
    assert rec is not None
    assert rec["outage_s"] == 0.0 or rec["fault_invisible"] is True
