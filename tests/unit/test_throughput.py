"""§7.1 T1-T9 (throughput, sustainability, peak sustainable rate)."""

from __future__ import annotations

import pandas as pd

from rmqbench.metrics.throughput import (
    bin_rates,
    is_config_sustainable,
    is_sustainable,
    peak_sustainable,
    scan_series,
    steady_throughput,
)
from rmqbench.spec import SustainSpec
from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder
from tests.fixtures.synthetic_run_scenarios import ns, steady_run

S = SustainSpec()


def test_T1_consumed_mean_and_repeat_deliveries():
    b = SyntheticRunBuilder("t1")
    b.set_workload(rate_total=100, warmup_s=15, duration_s=60)
    for i in range(80 * 100):
        t = i / 100
        b.add_pub_row(seq=i, t_intended_ns=ns(t), t_send_ns=ns(t), t_confirm_ns=ns(t + 0.001))
        b.add_deliv_row(seq=i, t_send_ns=ns(t), t_recv_ns=ns(t + 0.002))
    base = steady_throughput(b.build())
    assert base["consumed_mean"] == 100.0
    # repeat deliveries of 600 messages inside W
    for i in range(2000, 2600):
        b.add_deliv_row(seq=i, t_send_ns=ns(i / 100), t_recv_ns=ns(i / 100 + 0.5), redelivered=True)
    run = b.build()
    tp = steady_throughput(run)
    assert tp["consumed_mean"] == 100.0
    assert tp["consumed_all_mean"] == 110.0
    rates = bin_rates(run)
    assert rates["consumed_all"].sum() == 8600 and rates["consumed"].sum() == 8000


def test_bin_rates_published_by_confirm_time():
    b = SyntheticRunBuilder("bins")
    b.set_workload(rate_total=10, warmup_s=0, duration_s=3)
    b.add_pub_row(seq=0, t_send_ns=ns(0.9), t_confirm_ns=ns(1.1))
    b.add_pub_row(seq=1, t_send_ns=ns(0.95), t_confirm_ns=0, outcome=3)
    r = bin_rates(b.build())
    assert r.loc[0, "offered"] == 2 and r.loc[0, "published"] == 0 and r.loc[1, "published"] == 1


def test_T2_consumed_940_of_1000_not_sustainable():
    ok, d = is_sustainable(steady_run(offered=1000, consumed=940).build(), S, flags=[])
    assert not ok and not d["c1_consumed"]


def test_T3_sustainable():
    ok, d = is_sustainable(steady_run(offered=1000, consumed=960, latency_ms=100).build(), S, flags=[])
    assert ok, d


def test_T4_depth_growth_over_limit():
    ok, d = is_sustainable(steady_run(offered=1000, consumed=960, depth_growth=1500).build(), S, flags=[])
    assert d["depth_growth_allowed"] == 1200
    assert not ok and not d["c2_depth"]


def test_T5_error_ratio():
    ok, d = is_sustainable(steady_run(offered=1000, consumed=960, error_fraction=0.002).build(), S, flags=[])
    assert abs(d["error_ratio"] - 0.002) < 1e-6
    assert not ok and not d["c4_errors"]


def test_client_limited_run_not_sustainable():
    ok, d = is_sustainable(steady_run(offered=1000, consumed=1000).build(), S, flags=["client_limited"])
    assert not ok and not d["c5_not_client_limited"]


def test_T6_config_majority():
    assert is_config_sustainable([True, True, False]) is True
    assert is_config_sustainable([True, True, False, False]) is False
    assert is_config_sustainable([True, False, False, False, False]) is False


def test_T7_knee():
    r = scan_series([500, 1000, 2000, 4000], [True, True, True, False])
    assert r == {"peak_sustainable": 2000, "first_failing_rate": 4000, "knee_found": True}


def test_T8_scan_stops_at_first_failure():
    assert scan_series([500, 1000, 2000, 4000], [True, False, True, False])["peak_sustainable"] == 500


def test_T9_all_or_none():
    r = scan_series([500, 1000, 2000, 4000], [True, True, True, True])
    assert r["peak_sustainable"] == 4000 and r["knee_found"] is False
    r = scan_series([500, 1000, 2000, 4000], [False, True, True, True])
    assert r["peak_sustainable"] is None


def test_peak_sustainable_table_per_series_unsorted_input():
    rows = pd.DataFrame({
        "experiment": ["e2"] * 8,
        "series_label": ["classic"] * 4 + ["quorum"] * 4,
        "rate_total_target": [4000, 500, 2000, 1000, 1000, 500, 2000, 4000],
        "sustainable_config": [False, True, True, True, False, True, False, False],
    })
    out = peak_sustainable(rows).set_index("series_label")
    assert out.loc["classic", "peak_sustainable"] == 2000
    assert out.loc["quorum", "peak_sustainable"] == 500
    assert out.loc["quorum", "first_failing_rate"] == 1000
