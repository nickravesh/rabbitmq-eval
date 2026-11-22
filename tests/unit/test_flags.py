"""Unit tests for run validity flags and client-bottleneck detection (FL1-FL4) per §7.1."""

import pytest
from rmqbench.metrics.flags import is_valid, run_flags
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder


def test_fl1_producer_cpu_saturation_triggers_client_limited(run_builder: SyntheticRunBuilder):
    """FL1: one producer with mean cpu_pct 90 in the window (threshold >= 85) -> client_limited."""
    run_builder.set_workload(warmup_s=5.0, duration_s=20.0, producers=1)
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # In the window [5s, 25s), record worker stats with cpu_pct = 90.0
    for s in range(5, 25):
        run_builder.add_worker_stat(
            t_ns=t0 + int(s * 1e9),
            role="producer",
            worker_id=0,
            cpu_pct=90.0,  # 90 >= 85
        )

    run_data = run_builder.build()
    flags = run_flags(run_data)

    assert "client_limited" in flags
    # Runs with client_limited are valid per §5.6 (though marked hollow on plots)
    assert is_valid(flags) is True


def test_fl2_pacer_lag_with_full_inflight_is_broker_limited(run_builder: SyntheticRunBuilder):
    """FL2: pacer_lag_ms_max >= 50 in 30 % of bins but inflight at the cap -> NOT client_limited (broker-limited)."""
    max_inflight = 500
    run_builder.meta["spec"]["workload"]["max_inflight"] = max_inflight
    run_builder.set_workload(warmup_s=0.0, duration_s=100.0, producers=1)
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # 100 bins:
    # 30 bins have pacer_lag_ms_max = 60.0 (>= 50)
    # but inflight is 500 (>= 0.9 * 500 = 450, at cap!)
    for s in range(100):
        if s < 30:
            lag = 60.0
            inflight = 500.0
        else:
            lag = 2.0
            inflight = 100.0

        run_builder.add_worker_stat(
            t_ns=t0 + int(s * 1e9),
            role="producer",
            worker_id=0,
            cpu_pct=20.0,  # CPU low
            inflight=inflight,
            pacer_lag_ms_max=lag,
            loop_lag_ms_p99=1.0,
        )

    run_data = run_builder.build()
    flags = run_flags(run_data)

    # In-flight semaphore full -> broker-limited backpressure, NOT client-limited
    assert "client_limited" not in flags


def test_fl3_pacer_lag_with_low_inflight_is_client_limited(run_builder: SyntheticRunBuilder):
    """FL3: same (pacer lag >= 50 in 30% of bins) but inflight far below cap -> client_limited."""
    max_inflight = 500
    run_builder.meta["spec"]["workload"]["max_inflight"] = max_inflight
    run_builder.set_workload(warmup_s=0.0, duration_s=100.0, producers=1)
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # 100 bins:
    # 30 bins have pacer_lag_ms_max = 60.0 (>= 50)
    # and inflight is only 10.0 (< 0.9 * 500 = 450)
    for s in range(100):
        if s < 30:
            lag = 60.0
            inflight = 10.0
        else:
            lag = 2.0
            inflight = 10.0

        run_builder.add_worker_stat(
            t_ns=t0 + int(s * 1e9),
            role="producer",
            worker_id=0,
            cpu_pct=20.0,
            inflight=inflight,
            pacer_lag_ms_max=lag,
            loop_lag_ms_p99=1.0,
        )

    run_data = run_builder.build()
    flags = run_flags(run_data)

    # Low inflight + high pacer lag means Python client couldn't keep up -> client_limited
    assert "client_limited" in flags


def test_fl4_unexpected_messages_invalidates_run(run_builder: SyntheticRunBuilder):
    """FL4: unexpected = 2 -> run invalid (is_valid is False)."""
    run_builder.set_workload(producers=1, consumers=1, confirms=True)
    t0 = run_builder.meta["t_marks"]["t0_ns"]

    # 2 unexpected deliveries (keys not in publish log)
    run_builder.add_deliv_row(seq=999, producer_id=99, t_recv_ns=t0 + 1_000_000)
    run_builder.add_deliv_row(seq=1000, producer_id=99, t_recv_ns=t0 + 2_000_000)

    run_data = run_builder.build()
    flags = run_flags(run_data)

    assert "unexpected_messages" in flags
    assert is_valid(flags) is False
