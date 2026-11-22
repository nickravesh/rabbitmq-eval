"""§7.1 FL1-FL4 and the other §5.6 flags."""

from __future__ import annotations

from rmqbench.metrics.flags import (
    bench_cpu_saturated,
    client_limited,
    is_valid,
    run_flags,
    sampler_gaps,
)
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder
from tests.fixtures.synthetic_run_scenarios import ns, steady_run


def _worker_run(cpu=10.0, lag_bins=0, inflight=0.0, n_bins=60, warmup_s=15) -> SyntheticRunBuilder:
    b = SyntheticRunBuilder("fl")
    b.set_workload(rate_total=1000, warmup_s=warmup_s, duration_s=n_bins, max_inflight=2000)
    for k in range(n_bins + warmup_s):
        in_w = k >= warmup_s
        lag = 80.0 if in_w and (k - warmup_s) < lag_bins else 1.0
        b.add_worker_stat(t_ns=ns(k + 0.5), role="producer", worker_id=0, cpu_pct=cpu if in_w else 5.0,
                          pacer_lag_ms_max=lag, inflight=inflight, loop_lag_ms_p99=1.0)
    return b


def test_FL1_cpu():
    assert "client_limited" in run_flags(_worker_run(cpu=90).build())


def test_FL1_warmup_cpu_not_counted():
    b = _worker_run(cpu=10)
    b.add_worker_stat(t_ns=ns(1), role="producer", worker_id=0, cpu_pct=100.0)
    assert not client_limited(b.build())[0]


def test_FL2_pacer_lag_with_full_inflight_is_broker_limited():
    assert "client_limited" not in run_flags(_worker_run(lag_bins=18, inflight=2000).build())


def test_FL3_pacer_lag_with_low_inflight_is_client_limited():
    assert "client_limited" in run_flags(_worker_run(lag_bins=18, inflight=10).build())


def test_pacer_lag_in_10_percent_of_bins_is_not_enough():
    assert not client_limited(_worker_run(lag_bins=6, inflight=10).build())[0]


def test_loop_lag_p95():
    b = SyntheticRunBuilder("ll")
    b.set_workload(rate_total=1000, warmup_s=0, duration_s=20)
    for k in range(20):
        b.add_worker_stat(t_ns=ns(k + 0.5), role="consumer", worker_id=1, cpu_pct=20,
                          loop_lag_ms_p99=25.0 if k < 2 else 1.0, pacer_lag_ms_max=float("nan"))
    assert client_limited(b.build())[0]


def test_FL4_unexpected_invalid():
    b = steady_run(offered=10, warmup_s=0, duration_s=2)
    b.set_unexpected(0, 2)
    flags = run_flags(b.build())
    assert "unexpected_messages" in flags
    assert is_valid(flags) is False


def test_validity_rules():
    assert is_valid(["client_limited", "bench_cpu_saturated", "drain_incomplete", "sampler_gaps"])
    assert not is_valid(["returned_messages"])
    assert not is_valid(["env_mismatch"])
    assert not is_valid([], status="failed")


def test_bench_cpu_saturated():
    b = steady_run(offered=10, warmup_s=0, duration_s=10)  # BENCH_CPUS = 3 -> threshold 270 %
    for k in range(10):
        b.add_container_stat(t_ns=ns(k + 0.5), container="bench", cpu_pct=280 if k < 3 else 100)
    sat, frac = bench_cpu_saturated(b.build())
    assert sat and abs(frac - 0.3) < 1e-9


def test_bench_cpu_not_saturated_at_20_percent():
    b = steady_run(offered=10, warmup_s=0, duration_s=10)
    for k in range(10):
        b.add_container_stat(t_ns=ns(k + 0.5), container="bench", cpu_pct=280 if k < 2 else 100)
    assert not bench_cpu_saturated(b.build())[0]


def test_sampler_gaps():
    b = SyntheticRunBuilder("sg")
    b.set_workload(rate_total=10, warmup_s=0, duration_s=20)
    for k in list(range(0, 5)) + list(range(12, 20)):
        b.add_queue_sample(t_ns=ns(k + 0.5))
    assert sampler_gaps(b.build())
    b2 = SyntheticRunBuilder("sg2")
    b2.set_workload(rate_total=10, warmup_s=0, duration_s=20)
    for k in list(range(0, 5)) + list(range(9, 20)):  # 4.5 -> 9.5 = exactly 5 s: allowed
        b2.add_queue_sample(t_ns=ns(k + 0.5))
    assert not sampler_gaps(b2.build())


def test_sampler_gap_inside_fault_window_ignored():
    b = SyntheticRunBuilder("sgf")
    b.set_fault(t_fault_s=10, t_stop_s=40, warmup_s=2)
    for k in list(range(0, 11)) + list(range(30, 40)):
        b.add_queue_sample(t_ns=ns(k + 0.5))
    assert not sampler_gaps(b.build())


def test_cpu_oversubscribed_and_redelivery_risk():
    b = steady_run(offered=10, warmup_s=0, duration_s=2)
    b.set_workload(rate_total=10, warmup_s=0, duration_s=2, producers=2, consumers=2, queue_type="quorum")
    for _ in range(15):
        b.add_deliv_row(seq=3, t_send_ns=ns(0.3), t_recv_ns=ns(1.0), redelivered=True)
    flags = run_flags(b.build())
    assert "cpu_oversubscribed" in flags
    assert "redelivery_limit_risk" in flags
