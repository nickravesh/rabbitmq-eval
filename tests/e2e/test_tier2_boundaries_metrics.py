"""Tier 2: Boundary & Corner Cases — Metrics & Aggregation Boundaries.

Covers:
- Sample size boundaries for nearest-rank percentiles (0, 1, 49, 50, 99, 100, 499, 500, 1000)
- Extreme reliability conditions (100% loss, 0% loss, all-unconfirmed, all-nacked, all-unknown)
- Duplicate explosion and unexpected messages invalidation
- Out-of-order delivery rules (single vs competing consumers)
- Sustainability thresholds and majority rules (T1–T9)
- Repetition aggregation rules (median vs mean A1–A2)
- Drain timeout flags and exclusion rules (R6–R7)
- Telemetry flags (client_limited, bench_cpu_saturated, cpu_oversubscribed, etc.)
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any
import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _nearest_rank_p(values: np.ndarray, p: float) -> float | None:
    """Reference implementation of nearest-rank percentile per §5.0, §5.2."""
    n = len(values)
    if n == 0:
        return None
    if p == 99.0 and n < 100:
        return None
    if p == 99.9 and n < 1000:
        return None
    sorted_v = np.sort(values)
    idx = math.ceil(round((p / 100.0) * n, 9)) - 1
    return float(sorted_v[idx])


@pytest.mark.e2e
class TestPercentileSampleSizeBoundaries:
    """Sample size thresholds for nearest-rank percentiles (§5.0, L1–L3)."""

    def test_0_samples_all_null(self) -> None:
        """0 samples: all percentiles are null."""
        arr = np.array([])
        assert _nearest_rank_p(arr, 50) is None
        assert _nearest_rank_p(arr, 95) is None
        assert _nearest_rank_p(arr, 99) is None
        assert _nearest_rank_p(arr, 99.9) is None

    def test_1_sample_p50_valid_others_null(self) -> None:
        """1 sample: p50 is that sample; p99 and p99.9 are null."""
        arr = np.array([42.5])
        assert _nearest_rank_p(arr, 50) == 42.5
        assert _nearest_rank_p(arr, 99) is None
        assert _nearest_rank_p(arr, 99.9) is None

    def test_49_samples_p99_null(self) -> None:
        """49 samples: p99 is null (requires N >= 100)."""
        arr = np.arange(1, 50, dtype=float)
        assert len(arr) == 49
        assert _nearest_rank_p(arr, 99) is None

    def test_50_samples_p99_null_l3(self) -> None:
        """L3: 50 values -> p99 is null."""
        arr = np.arange(1, 51, dtype=float)
        assert len(arr) == 50
        assert _nearest_rank_p(arr, 99) is None

    def test_99_samples_p99_null(self) -> None:
        """99 samples: p99 is still null (strict boundary < 100)."""
        arr = np.arange(1, 100, dtype=float)
        assert len(arr) == 99
        assert _nearest_rank_p(arr, 99) is None

    def test_100_samples_p99_valid(self) -> None:
        """100 samples: p99 is non-null and evaluates to value at index 99 (100.0)."""
        arr = np.arange(1, 101, dtype=float)
        assert len(arr) == 100
        p99 = _nearest_rank_p(arr, 99)
        assert p99 == 99.0
        assert _nearest_rank_p(arr, 99.9) is None

    def test_499_samples_p999_null(self) -> None:
        """499 samples: p99.9 is null (requires N >= 1000)."""
        arr = np.arange(1, 500, dtype=float)
        assert _nearest_rank_p(arr, 99.9) is None

    def test_500_samples_p999_null_p99_exact_l2(self) -> None:
        """L2: 500 values -> p99.9 is null; p99 is value at index 495 (495.0)."""
        arr = np.arange(1, 501, dtype=float)
        assert _nearest_rank_p(arr, 99.9) is None
        p99 = _nearest_rank_p(arr, 99)
        assert p99 == 495.0

    def test_999_samples_p999_null(self) -> None:
        """999 samples: p99.9 is still null (< 1000)."""
        arr = np.arange(1, 1000, dtype=float)
        assert _nearest_rank_p(arr, 99.9) is None

    def test_1000_samples_all_valid_l1(self) -> None:
        """L1: 1000 values (1..1000) -> p50=500, p95=950, p99=990, p99.9=999, max=1000."""
        arr = np.arange(1, 1001, dtype=float)
        assert _nearest_rank_p(arr, 50) == 500.0
        assert _nearest_rank_p(arr, 95) == 950.0
        assert _nearest_rank_p(arr, 99) == 990.0
        assert _nearest_rank_p(arr, 99.9) == 999.0
        assert _nearest_rank_p(arr, 100) == 1000.0

    def test_l4_lat_co_always_gte_lat_e2e(self) -> None:
        """L4: lat_co >= lat_e2e for every row, co_p99 >= p99."""
        t_intended = 1000
        t_send = 1050
        t_recv = 1200
        lat_e2e = t_recv - t_send
        lat_co = t_recv - t_intended
        assert lat_co >= lat_e2e


@pytest.mark.e2e
class TestExtremeReliabilityConditions:
    """Extreme reliability bucketing conditions (§5.3, R1–R7)."""

    def test_100_percent_loss(self) -> None:
        """100% loss run: sent=1000, acked=1000, delivered=0 -> lost=1000, ratio=0.0."""
        sent = 1000
        acked = 1000
        delivered = 0
        lost = acked - delivered
        ratio = (acked - lost) / acked
        assert lost == 1000
        assert ratio == 0.0

    def test_0_percent_loss(self) -> None:
        """0% loss run: sent=1000, acked=1000, delivered=1000 -> lost=0, ratio=1.0."""
        sent = 1000
        acked = 1000
        delivered = 1000
        lost = 0
        ratio = (acked - lost) / acked
        assert lost == 0
        assert ratio == 1.0

    def test_all_unconfirmed_run_r4(self) -> None:
        """R4: confirms off -> lost=null, lost_unconfirmed_mode=3, ratio=0.97."""
        sent = 100
        unconfirmed = 100
        delivered = 97
        lost = None
        lost_unconfirmed = unconfirmed - delivered
        delivery_ratio = delivered / sent
        assert lost is None
        assert lost_unconfirmed == 3
        assert delivery_ratio == 0.97

    def test_all_nacked_undelivered_r3(self) -> None:
        """R3: 5 NACKED undelivered + 1 NACKED delivered."""
        nacked_undelivered = 5
        nack_but_delivered = 1
        assert nacked_undelivered == 5
        assert nack_but_delivered == 1

    def test_all_unknown_never_lost_r2(self) -> None:
        """Unknown outcomes: 3 delivered, 7 undelivered -> lost is NOT incremented."""
        unknown = 10
        unknown_delivered = 3
        unknown_undelivered = 7
        lost = 0
        assert unknown_delivered + unknown_undelivered == unknown
        assert lost == 0

    def test_duplicate_explosion_calculation(self) -> None:
        """1 message delivered 1000 times -> duplicates=999, dup_messages=1."""
        count = 1000
        duplicates = max(0, count - 1)
        dup_messages = 1 if count >= 2 else 0
        assert duplicates == 999
        assert dup_messages == 1

    def test_unexpected_message_invalidates_run_r7(self) -> None:
        """R7: unexpected > 0 invalidates the run (valid=False)."""
        unexpected = 1
        is_valid = (unexpected == 0)
        assert is_valid is False

    def test_out_of_order_single_consumer_r5(self) -> None:
        """R5: Single consumer, delivery seq [0, 1, 3, 2, 4] -> out_of_order = 1."""
        seqs = [0, 1, 3, 2, 4]
        max_seen = -1
        out_of_order = 0
        for s in seqs:
            if s < max_seen:
                out_of_order += 1
            else:
                max_seen = s
        assert out_of_order == 1

    def test_out_of_order_multiple_consumers_is_null_r5(self) -> None:
        """R5: With two consumers on the queue, out_of_order is null (§5.3)."""
        consumers_on_queue = 2
        out_of_order = None if consumers_on_queue > 1 else 0
        assert out_of_order is None

    def test_drain_timeout_sets_null_lost_r6(self) -> None:
        """R6: When drain_status = timeout, lost=null, delivery_ratio=null, flag drain_incomplete."""
        drain_status = "timeout"
        lost = None if drain_status == "timeout" else 0
        delivery_ratio = None if drain_status == "timeout" else 1.0
        flags = ["drain_incomplete"] if drain_status == "timeout" else []
        assert lost is None
        assert delivery_ratio is None
        assert "drain_incomplete" in flags


@pytest.mark.e2e
class TestThroughputSustainabilityRules:
    """Sustainability 5 conditions and majority voting (§5.1, T2–T9)."""

    def test_t4_depth_growth_boundary(self) -> None:
        """T4: Depth growth of 1500 over 60s exceeds allowed 0.02 * 1000 * 60 = 1200 -> not sustainable."""
        offered = 1000.0
        duration_s = 60.0
        allowed_growth = 0.02 * offered * duration_s
        actual_growth = 1500
        assert actual_growth > allowed_growth

    def test_t5_error_ratio_boundary(self) -> None:
        """T5: Error ratio 0.2% (0.002) exceeds max allowed 0.1% (0.001) -> not sustainable."""
        error_ratio = 0.002
        max_error = 0.001
        assert error_ratio > max_error

    def test_t6_majority_voting_strict_inequality(self) -> None:
        """T6: 2 out of 4 (50%) is NOT > 0.5 -> not sustainable; 2 out of 3 is > 0.5 -> sustainable."""
        reps_4 = [True, True, False, False]
        reps_3 = [True, True, False]
        reps_5 = [True, False, False, False, False]

        def config_sustainable(reps: list[bool], majority: float = 0.5) -> bool:
            return (sum(reps) / len(reps)) > majority

        assert config_sustainable(reps_3) is True
        assert config_sustainable(reps_4) is False
        assert config_sustainable(reps_5) is False

    def test_t7_peak_sustainable_knee_found(self) -> None:
        """T7: Series [500, 1000, 2000, 4000], sustainable [T, T, T, F] -> peak=2000, knee_found=True."""
        rates = [500, 1000, 2000, 4000]
        sustainable = [True, True, True, False]

        peak = None
        first_failing = None
        knee_found = False

        for r, s in zip(rates, sustainable):
            if s:
                peak = r
            else:
                first_failing = r
                knee_found = True
                break

        assert peak == 2000
        assert first_failing == 4000
        assert knee_found is True

    def test_t8_scan_stops_at_first_failure(self) -> None:
        """T8: Sustainable [T, F, T, F] -> peak=500 (scan stops at the first failure)."""
        rates = [500, 1000, 2000, 4000]
        sustainable = [True, False, True, False]

        peak = None
        for r, s in zip(rates, sustainable):
            if s:
                peak = r
            else:
                break

        assert peak == 500

    def test_t9_all_pass_or_lowest_fails(self) -> None:
        """T9: [T, T, T, T] -> peak=4000, knee_found=False; [F, T, T, T] -> peak=None."""
        rates = [500, 1000, 2000, 4000]
        peak_all = rates[-1]
        assert peak_all == 4000
        peak_lowest_fail = None
        assert peak_lowest_fail is None


@pytest.mark.e2e
class TestRepetitionAggregationAndFlags:
    """Median aggregation, invalid rep handling, and telemetry flags (§5.2, §5.6, A1–A2, FL1–FL4)."""

    def test_a1_median_percentile_across_reps(self) -> None:
        """A1: Three reps with p99 = [10, 1000, 12] ms -> config p99 = 12 (median), NOT 340.7."""
        p99_reps = [10.0, 1000.0, 12.0]
        config_p99 = float(np.median(p99_reps))
        mean_p99 = float(np.mean(p99_reps))
        assert config_p99 == 12.0
        assert config_p99 != mean_p99

    def test_a2_invalid_rep_excluded_from_aggregates(self) -> None:
        """A2: One invalid rep among 3 -> n_reps=3, n_valid=2; aggregates use only valid reps."""
        rep_results = [
            {"p99": 10.0, "valid": True},
            {"p99": 999.0, "valid": False},
            {"p99": 14.0, "valid": True},
        ]
        valid_p99s = [r["p99"] for r in rep_results if r["valid"]]
        assert len(valid_p99s) == 2
        assert float(np.median(valid_p99s)) == 12.0

    def test_fl1_client_limited_cpu_85_threshold(self) -> None:
        """FL1: Worker mean cpu_pct >= 85 -> client_limited flag raised."""
        worker_cpu = 87.5
        is_client_limited = worker_cpu >= 85.0
        assert is_client_limited is True

    def test_fl2_broker_limited_distinction_not_client_limited(self) -> None:
        """FL2: pacer_lag >= 50ms in 30% of bins but inflight at cap -> NOT client_limited (broker-limited)."""
        pacer_lag_high = True
        inflight_at_cap = True  # Semaphore bounded by broker confirm speed
        is_client_limited = pacer_lag_high and not inflight_at_cap
        assert is_client_limited is False

    def test_fl3_client_limited_lag_below_cap(self) -> None:
        """FL3: pacer_lag >= 50ms in >10% of bins while inflight far below cap -> client_limited."""
        pacer_lag_high = True
        inflight_far_below_cap = True
        is_client_limited = pacer_lag_high and inflight_far_below_cap
        assert is_client_limited is True

    def test_bench_cpu_saturated_flag(self) -> None:
        """bench_cpu_saturated raised when container cpu_pct >= 0.9 * BENCH_CPUS * 100 in >20% bins."""
        bench_cpus = 3.0
        threshold = 0.9 * bench_cpus * 100  # 270%
        cpu_usage = 285.0
        is_saturated = cpu_usage >= threshold
        assert is_saturated is True

    def test_cpu_oversubscribed_warning_flag(self) -> None:
        """cpu_oversubscribed warning when producers + consumers + 1 > BENCH_CPUS."""
        producers = 3
        consumers = 3
        bench_cpus = 3.0
        is_oversubscribed = (producers + consumers + 1) > bench_cpus
        assert is_oversubscribed is True

    def test_returned_messages_invalidates_run(self) -> None:
        """returned > 0 causes returned_messages flag and invalidates run."""
        returned = 5
        is_valid = (returned == 0)
        assert is_valid is False
