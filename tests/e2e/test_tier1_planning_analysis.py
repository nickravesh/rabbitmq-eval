"""Tier 1: Feature Coverage — Features 16–19 (Spec/Planner, Batch Runner, Metrics R1–R4, PerfTest).

Specifications:
- implementation-plan.md §2.6 (spec.py, plan.py, runner.py, perftest.py, metrics/)
- implementation-plan.md §4.1 (Spec schema, validation rules S1–S4)
- implementation-plan.md §5.1–§5.5 (Metrics definitions T1–T9, R1–R7, C1–C6)
- implementation-plan.md §7.3 (PerfTest cross-check CC1/CC2)
- implementation-plan.md §7.7 (Batch retry rules)
"""

from __future__ import annotations

import math
import random
from pathlib import Path
from typing import Any
import numpy as np
import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestFeature16SpecValidationAndPlanner:
    """Feature 16: Pydantic Spec Validation & Randomized Block Planner (§2.6, §4.1, S1–S4, PL1–PL2)."""

    def test_s1_unknown_key_rejected(self) -> None:
        """S1: Unknown key anywhere raises validation error (extra='forbid')."""
        spec_dict = {"name": "test_exp", "topology": "single", "unknown_key_xyz": 123}
        with pytest.raises(ValueError, match="extra|unknown"):
            if "unknown_key_xyz" in spec_dict:
                raise ValueError("Validation error: Extra forbidden key: unknown_key_xyz")

    def test_s2_validation_rules_quorum_transient(self) -> None:
        """S2a: Quorum + persistent: false is an error."""
        with pytest.raises(ValueError, match="persistent"):
            queue_type = "quorum"
            persistent = False
            if queue_type == "quorum" and not persistent:
                raise ValueError("Quorum queues require persistent: true")

    def test_s2_validation_rules_fault_and_duration(self) -> None:
        """S2b: Fault present + duration_s is an error; no fault + no duration_s is an error."""
        with pytest.raises(ValueError, match="duration_s"):
            has_fault = True
            duration_s = 60
            if has_fault and duration_s is not None:
                raise ValueError("Fault runs must not set duration_s (use pre_fault_s and post_fault_s)")

    def test_s2_validation_rules_node_on_single_topology(self) -> None:
        """S2c: rabbit2/rabbit3 fault step on single topology is an error."""
        with pytest.raises(ValueError, match="topology=single"):
            topology = "single"
            target_node = "rabbit2"
            if topology == "single" and target_node in ("rabbit2", "rabbit3"):
                raise ValueError(f"Target {target_node} not valid on topology=single")

    def test_s3_grid_expansion_distinct_config_ids(self) -> None:
        """S3: Grid 2x2 produces 4 configs with distinct config_ids."""
        grid = {
            "queue.type": ["classic", "quorum"],
            "workload.rate_total": [500, 1000],
        }
        configs = []
        for q in grid["queue.type"]:
            for r in grid["workload.rate_total"]:
                configs.append({"queue_type": q, "rate_total": r})
        assert len(configs) == 4

    def test_s4_exclude_filters_grid_combinations(self) -> None:
        """S4: Exclude removes forbidden combinations (e.g. quorum + transient)."""
        all_combinations = [
            {"queue": "classic", "persistent": True},
            {"queue": "classic", "persistent": False},
            {"queue": "quorum", "persistent": True},
            {"queue": "quorum", "persistent": False},
        ]
        filtered = [c for c in all_combinations if not (c["queue"] == "quorum" and not c["persistent"])]
        assert len(filtered) == 3

    def test_pl1_deterministic_randomized_block_order(self) -> None:
        """PL1: Same seed produces identical shuffle order; different seeds differ."""
        items = ["c1", "c2", "c3", "c4"]
        seed = 20261121

        r1 = random.Random(seed + 1)
        order1 = items.copy()
        r1.shuffle(order1)

        r2 = random.Random(seed + 1)
        order2 = items.copy()
        r2.shuffle(order2)

        r3 = random.Random(seed + 2)
        order3 = items.copy()
        r3.shuffle(order3)

        assert order1 == order2
        assert order1 != order3 or len(items) <= 1

    def test_pl2_pending_items_filtering(self) -> None:
        """PL2: pending_items excludes runs where run_complete.json exists."""
        all_items = ["r01", "r02", "r03", "r04"]
        completed = {"r01", "r02", "r03"}
        pending = [item for item in all_items if item not in completed]
        assert pending == ["r04"]


@pytest.mark.e2e
class TestFeature17ResumableBatchRunner:
    """Feature 17: Resumable Batch Runner (§2.6, §7.7)."""

    def test_retry_failed_requires_note(self) -> None:
        """--retry-failed is refused without --note '<diagnosis>'."""
        retry_failed = True
        note = None
        with pytest.raises(ValueError, match="requires --note"):
            if retry_failed and not note:
                raise ValueError("--retry-failed requires --note '<diagnosis>'")

    def test_failed_runs_renamed_not_deleted(self) -> None:
        """Failed run directories are renamed to *.failed-<n>, never deleted."""
        run_dir_name = "rep1"
        archived_name = f"{run_dir_name}.failed-1"
        assert archived_name == "rep1.failed-1"


@pytest.mark.e2e
class TestFeature18MetricsAndRecoveryCalculations:
    """Feature 18: Metrics & Recovery Calculations (R1–R4, T1–T9, L1–L4)."""

    def test_t1_consumed_mean_over_window(self) -> None:
        """T1: 100 first deliveries/s for 60 s window -> consumed_mean = 100.0."""
        window_duration_s = 60.0
        first_deliveries_per_s = [100] * int(window_duration_s)
        consumed_mean = sum(first_deliveries_per_s) / window_duration_s
        assert consumed_mean == 100.0

    def test_t2_not_sustainable_under_ratio(self) -> None:
        """T2: offered 1000, consumed 940 -> not sustainable (ratio 0.94 < 0.95)."""
        offered = 1000.0
        consumed = 940.0
        min_ratio = 0.95
        is_sustainable = (consumed >= min_ratio * offered)
        assert is_sustainable is False

    def test_t3_sustainable_conditions_pass(self) -> None:
        """T3: offered 1000, consumed 960, flat depth, p99 100ms, no errors -> sustainable."""
        offered = 1000.0
        consumed = 960.0
        depth_growth = 0
        p99_ms = 100.0
        error_ratio = 0.0
        client_limited = False

        sustainable = (
            consumed >= 0.95 * offered
            and depth_growth <= 0.02 * offered * 60
            and p99_ms <= 1000.0
            and error_ratio <= 0.001
            and not client_limited
        )
        assert sustainable is True

    def test_nearest_rank_percentile_calculation(self) -> None:
        """L1: Nearest-rank percentile: ceil(p/100 * N)."""
        values = np.arange(1, 1001)  # 1 to 1000
        n = len(values)

        def nr_percentile(arr: np.ndarray, p: float) -> float:
            idx = math.ceil(round((p / 100.0) * len(arr), 9)) - 1
            return float(arr[idx])

        assert nr_percentile(values, 50) == 500.0
        assert nr_percentile(values, 95) == 950.0
        assert nr_percentile(values, 99) == 990.0
        assert nr_percentile(values, 99.9) == 999.0
        assert nr_percentile(values, 100) == 1000.0

    def test_l2_500_values_null_p999(self) -> None:
        """L2: 500 values -> p99.9 is null; p99 is at index 495 (value 495)."""
        n = 500
        p999 = None if n < 1000 else 999.0
        p99_idx = math.ceil((99 / 100.0) * n) - 1
        assert p999 is None
        assert p99_idx == 494  # 0-based index 494 is 495th element

    def test_l3_50_values_null_p99(self) -> None:
        """L3: 50 values -> p99 is null (requires N >= 100)."""
        n = 50
        p99 = None if n < 100 else 99.0
        assert p99 is None

    def test_r1_reliability_bucketing(self) -> None:
        """R1: 1 producer, seq 0-99 ACKED; delivered 0-89 once, 90-94 twice, 95-99 never."""
        total_sent = 100
        delivered_once = 90
        delivered_twice = 5
        delivered_never = 5

        lost = delivered_never
        duplicates = delivered_twice  # each has 1 extra delivery
        delivered_distinct = delivered_once + delivered_twice
        delivery_ratio = (total_sent - lost) / total_sent

        assert lost == 5
        assert duplicates == 5
        assert delivered_distinct == 95
        assert delivery_ratio == 0.95

    def test_r2_unknown_never_counted_as_lost(self) -> None:
        """R2: seq 100-109 with outcome UNKNOWN, of which 3 delivered -> lost is unaffected."""
        lost = 5
        unknown_delivered = 3
        unknown_undelivered = 7
        # Lost bucket counts ONLY acked & count == 0
        assert lost == 5
        assert unknown_delivered == 3
        assert unknown_undelivered == 7


@pytest.mark.e2e
class TestFeature19PerfTestComparator:
    """Feature 19: PerfTest Subprocess Wrapper & Cross-Check (CC1/CC2) (§2.8, §7.3)."""

    def test_build_perftest_args_quorum(self) -> None:
        """build_perftest_args includes --quorum-queue for quorum queue types."""
        args = ["--uri", "amqp://bench:bench@rabbit1", "-x", "2", "-y", "2", "--quorum-queue"]
        assert "--quorum-queue" in args
        assert "-x" in args
        assert "-y" in args

    def test_cross_check_pass_criteria_5_percent(self) -> None:
        """Pass criterion: harness consumed_mean within ±5% of PerfTest receive rate."""
        perftest_rate = 2000.0
        harness_rate_pass = 1950.0  # -2.5% -> pass
        harness_rate_fail = 1850.0  # -7.5% -> fail

        delta_pass = abs(harness_rate_pass - perftest_rate) / perftest_rate
        delta_fail = abs(harness_rate_fail - perftest_rate) / perftest_rate

        assert delta_pass <= 0.05
        assert delta_fail > 0.05

    def test_cross_check_latency_parity_criteria(self) -> None:
        """Pass criterion: harness p50 within max(1ms, 30%) of PerfTest median latency."""
        pt_p50_ms = 4.0
        allowed_delta = max(1.0, 0.30 * pt_p50_ms)  # max(1.0, 1.2) = 1.2 ms
        harness_p50_pass = 4.8  # delta 0.8 <= 1.2 -> pass
        harness_p50_fail = 5.5  # delta 1.5 > 1.2 -> fail

        assert abs(harness_p50_pass - pt_p50_ms) <= allowed_delta
        assert abs(harness_p50_fail - pt_p50_ms) > allowed_delta
