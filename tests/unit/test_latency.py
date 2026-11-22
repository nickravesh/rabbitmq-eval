"""§7.1 L1-L4 and the pooled CDF (§5.2)."""

from __future__ import annotations

import numpy as np

from rmqbench.metrics.latency import latency_stats, percentile_nearest_rank, pooled_cdf, window_latencies
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder
from tests.fixtures.synthetic_run_scenarios import latencies_1_to, ns, steady_run


def test_L1_nearest_rank_1_to_1000():
    v = latencies_1_to(1000)
    assert percentile_nearest_rank(v, 50) == 500
    assert percentile_nearest_rank(v, 95) == 950
    assert percentile_nearest_rank(v, 99) == 990
    assert percentile_nearest_rank(v, 99.9) == 999
    assert percentile_nearest_rank(v, 100) == 1000


def test_L1_order_independent():
    v = latencies_1_to(1000)
    rng = np.random.default_rng(1)
    assert percentile_nearest_rank(rng.permutation(v), 99) == 990


def test_L2_500_values():
    v = latencies_1_to(500) * 3.0
    assert percentile_nearest_rank(v, 99.9) is None
    assert percentile_nearest_rank(v, 99) == np.sort(v)[495 - 1]  # 1-based index 495


def test_L3_50_values():
    assert percentile_nearest_rank(latencies_1_to(50), 99) is None
    assert percentile_nearest_rank(latencies_1_to(50), 50) == 25


def test_L4_co_latency_never_below_e2e():
    b = SyntheticRunBuilder("l4")
    b.set_workload(rate_total=200, warmup_s=1, duration_s=10)
    rng = np.random.default_rng(7)
    for i in range(2200):
        t_int = i / 200
        lag = float(rng.exponential(0.003))       # scheduling lag t_send - t_intended
        lat = float(rng.exponential(0.002)) + 0.0005
        b.add_pub_row(seq=i, t_intended_ns=ns(t_int), t_send_ns=ns(t_int + lag),
                      t_confirm_ns=ns(t_int + lag + 0.001))
        b.add_deliv_row(seq=i, t_send_ns=ns(t_int + lag), t_recv_ns=ns(t_int + lag + lat))
    run = b.build()
    lat = window_latencies(run)
    assert len(lat) > 0
    assert (lat["lat_co_ms"] >= lat["lat_e2e_ms"]).all()
    s = latency_stats(run)
    assert s["co_p99"] >= s["p99"]


def test_latency_uses_first_deliveries_in_window_only():
    b = steady_run(offered=100, warmup_s=5, duration_s=10, latency_ms=10)
    # a redelivery 5 s later must not count; nor a message sent during warm-up
    b.add_deliv_row(seq=700, t_send_ns=ns(7.0), t_recv_ns=ns(12.0), redelivered=True)
    s = latency_stats(b.build())
    assert s["n"] == 1000
    assert s["max"] == 10.0


def test_confirm_latency_acked_rows_in_window():
    s = latency_stats(steady_run(offered=100, warmup_s=5, duration_s=10).build())
    assert s["confirm_p50"] == 2.0 and s["confirm_p99"] == 2.0


def test_pooled_cdf_points_and_min_n():
    runs = [steady_run(offered=100, warmup_s=1, duration_s=5, latency_ms=5).build() for _ in range(2)]
    cdf = pooled_cdf(runs)
    assert cdf["n"].iloc[0] == 1000
    assert 99.9 in cdf["percentile"].tolist()        # N = 1000 supports p99.9
    assert 99.95 not in cdf["percentile"].tolist()   # needs N >= 2000
    assert cdf["latency_ms"].is_monotonic_increasing
