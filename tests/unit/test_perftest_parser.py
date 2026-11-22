"""Unit tests for PerfTest output parser (PT1) per §7.1."""

from pathlib import Path
import pytest
from rmqbench.perftest import parse_perftest_output


def test_pt1_parse_perftest_sample(perftest_sample_text: str):
    """PT1: parser returns the expected number of per-second rows and final averages match summary line."""
    df = parse_perftest_output(perftest_sample_text)

    # Must produce 30 per-second rows
    assert len(df) == 30, f"Expected 30 per-second rows, got {len(df)}"

    # Check required columns per §2.6 / §6.1
    expected_cols = [
        "t_s",
        "send_rate",
        "recv_rate",
        "lat_min_us",
        "lat_median_us",
        "lat_p75_us",
        "lat_p95_us",
        "lat_p99_us",
    ]
    for col in expected_cols:
        assert col in df.columns, f"Missing expected column '{col}' in parsed DataFrame"

    # Verify timeseries values
    assert df["t_s"].iloc[0] == 1.0
    assert df["t_s"].iloc[-1] == 30.0

    # Verify values on first row
    assert df["send_rate"].iloc[0] == pytest.approx(1998.0, rel=1e-3)
    assert df["recv_rate"].iloc[0] == pytest.approx(1990.0, rel=1e-3)
    assert df["lat_min_us"].iloc[0] == pytest.approx(310.0, rel=1e-3)
    assert df["lat_median_us"].iloc[0] == pytest.approx(535.0, rel=1e-3)
    assert df["lat_p75_us"].iloc[0] == pytest.approx(710.0, rel=1e-3)
    assert df["lat_p95_us"].iloc[0] == pytest.approx(1240.0, rel=1e-3)
    assert df["lat_p99_us"].iloc[0] == pytest.approx(2310.0, rel=1e-3)

    # Verify final aggregate averages over the steady period match the summary line
    # Summary line in fixture:
    # "total: 30.000s, sent: 2000 msg/s, confirmed: 2000 msg/s, received: 2000 msg/s, min/median/75th/95th/99th latency: 307/536/715/1245/2320 us"
    mean_recv = df["recv_rate"].mean()
    assert mean_recv == pytest.approx(2000.0, rel=0.01)

    mean_send = df["send_rate"].mean()
    assert mean_send == pytest.approx(2000.0, rel=0.01)

    mean_median_lat = df["lat_median_us"].mean()
    assert mean_median_lat == pytest.approx(536.0, rel=0.05)
