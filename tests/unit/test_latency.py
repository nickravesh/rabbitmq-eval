"""Unit tests for latency percentiles and coordinated omission (L1-L4) per §7.1."""

import numpy as np
import pandas as pd
import pytest
from rmqbench.metrics.latency import latency_stats, percentile_nearest_rank
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder


def test_l1_nearest_rank_percentiles_1000_values():
    """L1: latencies 1…1000 ms (1000 values) -> p50=500, p95=950, p99=990, p99.9=999, max=1000 (nearest rank)."""
    values = np.arange(1.0, 1001.0)  # 1 to 1000

    p50 = percentile_nearest_rank(values, 50.0)
    p95 = percentile_nearest_rank(values, 95.0)
    p99 = percentile_nearest_rank(values, 99.0)
    p999 = percentile_nearest_rank(values, 99.9)

    assert p50 == 500.0
    assert p95 == 950.0
    assert p99 == 990.0
    assert p999 == 999.0
    assert np.max(values) == 1000.0


def test_l2_nearest_rank_500_values():
    """L2: 500 values -> p99.9 = null (None); p99 = value at 1-based index 495."""
    values = np.linspace(10.0, 5000.0, 500)

    # N < 1000, so p99.9 must be None per §5.0
    p999 = percentile_nearest_rank(values, 99.9)
    assert p999 is None

    # p99 requires N >= 100, which holds for 500. 1-based index ceil(0.99 * 500) = 495 -> index 494
    p99 = percentile_nearest_rank(values, 99.0)
    assert p99 == pytest.approx(values[494])


def test_l3_nearest_rank_50_values():
    """L3: 50 values -> p99 = null (None) because N < 100."""
    values = np.arange(1.0, 51.0)

    # N < 100, so p99 must be None per §5.0
    p99 = percentile_nearest_rank(values, 99.0)
    assert p99 is None

    # p99.9 must also be None
    assert percentile_nearest_rank(values, 99.9) is None

    # p50 is still computable (N >= 2)
    p50 = percentile_nearest_rank(values, 50.0)
    # ceil(0.5 * 50) = 25 -> 1-based index 25 -> value 25.0
    assert p50 == 25.0


def test_l4_coordinated_omission_greater_or_equal(run_builder: SyntheticRunBuilder):
    """L4: for any run, lat_co >= lat_e2e for every row; co_p99 >= p99."""
    t0 = 1_000_000_000_000
    run_builder.set_workload(rate_total=100.0, warmup_s=1.0, duration_s=10.0)

    # Window W: [1.0s, 11.0s) relative to t0
    # Add messages where t_intended <= t_send (e.g. pacer lag or queued wait)
    np.random.seed(42)
    for i in range(200):
        t_intended = t0 + int((1.5 + i * 0.04) * 1e9)
        # Lag of 0 to 5 ms between intended and actual send
        lag_ns = int(np.random.uniform(0, 5) * 1e6)
        t_send = t_intended + lag_ns
        # Network/queue latency of 5 to 20 ms
        flight_ns = int(np.random.uniform(5, 20) * 1e6)
        t_recv = t_send + flight_ns

        run_builder.add_pub_row(
            seq=i,
            producer_id=0,
            t_intended_ns=t_intended,
            t_send_ns=t_send,
            t_confirm_ns=t_recv + 1_000_000,
            outcome=1,
        )
        run_builder.add_deliv_row(
            seq=i,
            producer_id=0,
            consumer_id=0,
            t_send_ns=t_send,
            t_recv_ns=t_recv,
            redelivered=False,
        )

    run_data = run_builder.build()
    stats = latency_stats(run_data)

    # §7.1 L4 MANDATE: lat_co >= lat_e2e for EVERY row
    merged = pd.merge(
        run_data.deliv,
        run_data.pub[["producer_id", "seq", "t_intended_ns"]],
        on=["producer_id", "seq"],
    )
    lat_e2e = merged["t_recv_ns"] - merged["t_send_ns"]
    lat_co = merged["t_recv_ns"] - merged["t_intended_ns"]
    assert (lat_co >= lat_e2e).all(), "lat_co must be >= lat_e2e for every row"

    # Verify return dict contains required metrics
    assert "p50" in stats
    assert "p95" in stats
    assert "p99" in stats
    assert "co_p99" in stats
    assert "max" in stats

    # Assert co_p99 >= p99
    assert stats["co_p99"] is not None
    assert stats["p99"] is not None
    assert stats["co_p99"] >= stats["p99"], f"co_p99 ({stats['co_p99']}) must be >= p99 ({stats['p99']})"
