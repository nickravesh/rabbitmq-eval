"""Unit tests for repetition aggregation (A1-A2) per §7.1."""

import pandas as pd
import pytest
from rmqbench.metrics.aggregate import aggregate_configs


def make_dummy_runs_df(p99_values: list[float], valid_flags: list[bool] | None = None) -> pd.DataFrame:
    """Helper to generate a minimal runs DataFrame with specified p99 values and validity flags."""
    n = len(p99_values)
    if valid_flags is None:
        valid_flags = [True] * n

    rows = []
    for i, (p99, valid) in enumerate(zip(p99_values, valid_flags), start=1):
        rows.append({
            "run_id": f"exp__cfg1__r{i:02d}",
            "experiment": "exp",
            "config_id": "cfg1",
            "label": "test_label",
            "rep": i,
            "topology": "single",
            "tool": "harness",
            "queue_type": "classic",
            "persistent": True,
            "confirms": True,
            "ack": "manual",
            "prefetch": 100,
            "size_bytes": 1024,
            "producers": 1,
            "consumers": 1,
            "rate_total_target": 1000.0,
            "pattern": "steady",
            "fault_name": "none",
            "status": "ok" if valid else "failed",
            "flags": "[]" if valid else "['client_limited']",
            "valid": valid,
            "offered_mean": 1000.0,
            "published_mean": 1000.0,
            "consumed_mean": 1000.0,
            "consumed_mb_s": 1.024,
            "sustainable": True,
            "p50_ms": 5.0,
            "p95_ms": 8.0,
            "p99_ms": p99,
            "p999_ms": p99 * 1.5,
            "max_ms": p99 * 2.0,
            "co_p99_ms": p99 + 1.0,
            "confirm_p50_ms": 4.0,
            "confirm_p99_ms": 7.0,
            "sent": 1000,
            "acked": 1000,
            "nacked": 0,
            "unknown": 0,
            "unconfirmed": 0,
            "returned": 0,
            "delivered_distinct": 1000,
            "lost": 0,
            "duplicates": 0,
            "delivery_ratio": 1.0,
            "drain_status": "complete",
        })
    return pd.DataFrame(rows)


def test_a1_median_percentile_aggregation_not_mean():
    """A1: three reps with p99 = 10, 1000, 12 ms -> config p99 = 12 (median), min 10, max 1000 - not 340.7."""
    runs_df = make_dummy_runs_df(p99_values=[10.0, 1000.0, 12.0], valid_flags=[True, True, True])

    configs_df = aggregate_configs(runs_df)
    assert len(configs_df) == 1
    row = configs_df.iloc[0]

    # Verify median is 12.0
    p99_median = row.get("p99_ms_median", row.get("p99_ms"))
    assert p99_median == pytest.approx(12.0), f"Expected median p99 to be 12.0, got {p99_median}"
    assert p99_median != pytest.approx(340.7, rel=0.1), "Percentiles must NEVER be averaged across reps!"

    # Verify min and max
    p99_min = row.get("p99_ms_min")
    if p99_min is not None:
        assert p99_min == pytest.approx(10.0)

    p99_max = row.get("p99_ms_max")
    if p99_max is not None:
        assert p99_max == pytest.approx(1000.0)


def test_a2_invalid_rep_excluded_from_aggregates():
    """A2: an invalid rep among 3 -> n_reps = 3, n_valid = 2; aggregates use 2 valid reps."""
    # Reps:
    # Rep 1: 10.0 ms, Valid
    # Rep 2: 9999.0 ms, INVALID
    # Rep 3: 20.0 ms, Valid
    runs_df = make_dummy_runs_df(
        p99_values=[10.0, 9999.0, 20.0],
        valid_flags=[True, False, True],
    )

    configs_df = aggregate_configs(runs_df)
    assert len(configs_df) == 1
    row = configs_df.iloc[0]

    assert row["n_reps"] == 3
    assert row["n_valid"] == 2

    # Aggregates must exclude the 9999.0 invalid value
    # Over [10.0, 20.0], median is 15.0, min is 10.0, max is 20.0
    p99_median = row.get("p99_ms_median", row.get("p99_ms"))
    assert p99_median == pytest.approx(15.0)

    p99_max = row.get("p99_ms_max")
    if p99_max is not None:
        assert p99_max == pytest.approx(20.0)
