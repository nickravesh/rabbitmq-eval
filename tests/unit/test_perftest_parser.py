"""PT1 (§7.1): parsers checked against a real capture of pivotalrabbitmq/perf-test:2.26.0.

Fixtures (captured 2026-11-22 on the single-node broker: 1P/1C, 1 KB, persistent, -c 500, -q 100,
-r 2000, -z 20, classic queue):
  tests/fixtures/perftest_2.26.0_sample.txt  console output
  tests/fixtures/perftest_2.26.0_sample.csv  the -o/--output-file CSV of the same run
"""

from __future__ import annotations

from pathlib import Path

import pytest

from rmqbench.perftest import (
    TIMESERIES_COLUMNS,
    build_perftest_args,
    parse_perftest_csv,
    parse_perftest_output,
    parse_perftest_summary,
)
from rmqbench.spec import PerfTestSpec, QueueSpec, RunConfig, WorkloadSpec, PhasesSpec

FIX = Path(__file__).resolve().parents[1] / "fixtures"
TXT = FIX / "perftest_2.26.0_sample.txt"
CSV = FIX / "perftest_2.26.0_sample.csv"


def test_PT1_console_rows_and_values():
    df = parse_perftest_output(TXT)
    assert len(df) == 20
    assert df["t_s"].tolist() == [float(i) for i in range(1, 21)]
    first = df.iloc[0]
    assert (first["send_rate"], first["recv_rate"]) == (2002, 2002)
    assert [first[c] for c in TIMESERIES_COLUMNS[3:]] == [113, 7519, 9926, 11404, 12515]
    assert first["lat_max_us"] == 15255
    assert first["confirm_lat_median_us"] == 5672


def test_PT1_summary_line():
    s = parse_perftest_summary(TXT)
    assert s["send_rate_avg"] == 2087
    assert s["recv_rate_avg"] == 2087
    assert s["consumer_latency_us"] == [98, 144, 156, 2487, 11535, 33549]
    assert s["confirm_latency_us"] == [172, 277, 294, 753, 19760, 42016]


def test_PT1_csv_and_console_agree():
    a = parse_perftest_output(TXT)
    b = parse_perftest_csv(CSV)
    assert len(b) == 20
    for c in TIMESERIES_COLUMNS:
        assert a[c].tolist() == b[c].tolist(), c


def test_PT1_per_second_mean_vs_summary_average():
    """The per-second rows average ~2001 msg/s; PerfTest's own 'rate avg' (2087) is computed
    differently, so §5.1 uses the per-second rows (DEV-007)."""
    df = parse_perftest_csv(CSV)
    assert df["recv_rate"].mean() == pytest.approx(2001.0, abs=2)
    assert df["recv_rate"].sum() == 40024


def test_old_fake_format_is_not_accepted_silently():
    assert parse_perftest_output("nothing to see\n").empty


def _cfg(queue_type: str, persistent: bool = True, ack: str = "manual") -> RunConfig:
    return RunConfig(
        config_id="c01", label="x", tool="perftest",
        queue=QueueSpec(type=queue_type),
        workload=WorkloadSpec(size_bytes=1024, persistent=persistent, rate_total=1),
        phases=PhasesSpec(),
        perftest=PerfTestSpec(producers=1, consumers=1, confirm_pending=500, prefetch=100, ack=ack,
                              time_s=60, extra_args=["-r", "2000"]),
    )


def test_build_args_classic():
    a = build_perftest_args(_cfg("classic"), "run1")
    s = " ".join(a)
    for frag in ["-x 1", "-y 1", "-s 1024", "-z 60", "-q 100", "-c 500", "-f persistent",
                 "-qa x-queue-type=classic", "-ad false", "-u bench.q.0", "--id run1", "-r 2000"]:
        assert frag in s
    assert "--quorum-queue" not in a and "-a" not in a


def test_build_args_quorum_transient_autoack():
    a = build_perftest_args(_cfg("quorum"), "run2")
    assert "--quorum-queue" in a and "x-queue-type=classic" not in a
    a = build_perftest_args(_cfg("classic", persistent=False, ack="auto"), "run3")
    assert "persistent" not in a and "-a" in a


def test_perftest_window_rate_weights_missing_rows():
    """DEV-009: a row printed after a 5-s reporter stall covers 5 s, not 1 s."""
    import pandas as pd

    from rmqbench.metrics.aggregate import perftest_window_rates

    ts = pd.DataFrame({"t_s": [15.0, 16.0, 17.0, 22.0, 23.0],
                       "recv_rate": [999.0, 1000.0, 1000.0, 200.0, 1000.0],
                       "send_rate": [999.0, 1000.0, 1000.0, 200.0, 1000.0]})
    recv, send, cov = perftest_window_rates(ts)
    # seconds 15..23: 1000 x 3 s + 200 x 5 s = 4000 messages over 8 s
    assert recv == 500.0 and send == 500.0
    assert cov == 0.5  # 4 rows for 8 s of window


def test_perftest_window_rate_equals_plain_mean_without_gaps():
    from rmqbench.metrics.aggregate import perftest_window_rates
    from rmqbench.perftest import parse_perftest_csv

    df = parse_perftest_csv(CSV)
    recv, _, cov = perftest_window_rates(df)
    assert cov == 1.0
    assert recv == pytest.approx(df[df["t_s"] > 15]["recv_rate"].mean(), rel=1e-3)
