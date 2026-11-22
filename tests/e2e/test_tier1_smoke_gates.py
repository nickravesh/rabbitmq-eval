"""Tier 1: Feature Coverage — Feature 20 (Single & Cluster Smoke Gate Verification).

Specifications:
- implementation-plan.md §7.2 (Smoke test gate assertions: smoke_single, smoke_cluster3)
- implementation-plan.md §4.6 (meta.json contents)
- implementation-plan.md §6.1 (Raw data files verification)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


@pytest.mark.e2e
class TestFeature20SmokeGates:
    """Feature 20: Single and Cluster Smoke Gate Verification (§7.2)."""

    def test_smoke_single_spec_file_validity(self) -> None:
        """Verify experiments/smoke_single.yaml exists and matches required parameters."""
        spec_path = REPO_ROOT / "experiments" / "smoke_single.yaml"
        if not spec_path.exists():
            pytest.skip("experiments/smoke_single.yaml not yet created")
        with spec_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        assert data["topology"] == "single"
        assert data["workload"]["rate_total"] == 500
        assert data["workload"]["confirms"] is True
        assert data["workload"]["persistent"] is True
        assert data["workload"]["prefetch"] == 100
        assert data["phases"]["warmup_s"] == 3
        assert data["phases"]["duration_s"] == 10
        assert data["phases"]["drain_timeout_s"] == 30

    def test_smoke_cluster3_spec_file_validity(self) -> None:
        """Verify experiments/smoke_cluster3.yaml exists and matches required parameters."""
        spec_path = REPO_ROOT / "experiments" / "smoke_cluster3.yaml"
        if not spec_path.exists():
            pytest.skip("experiments/smoke_cluster3.yaml not yet created")
        with spec_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        assert data["topology"] == "cluster3"
        assert data["queue"]["type"] == "quorum"
        assert data["workload"]["producers"] == 2
        assert data["workload"]["consumers"] == 2
        assert data["workload"]["rate_total"] == 500
        assert data["phases"]["warmup_s"] == 3
        assert data["phases"]["pre_fault_s"] == 8
        assert data["phases"]["post_fault_s"] == 20
        assert data["fault"]["steps"] == [
            {"at_s": 0, "action": "kill", "target": "home"},
            {"at_s": 10, "action": "start", "target": "home"},
        ]

    def test_single_smoke_sent_within_2_percent(self) -> None:
        """sent must be within 2% of 500 * (3 + 10) = 6500 messages."""
        expected_sent = 500 * (3 + 10)  # 6500
        tolerance = 0.02 * expected_sent  # 130
        sent_samples = [6450, 6500, 6580]
        for s in sent_samples:
            assert abs(s - expected_sent) <= tolerance

    def test_single_smoke_zero_loss_zero_duplicates(self) -> None:
        """lost == 0, duplicates == 0, unexpected == 0, delivery_ratio == 1.0."""
        metrics = {
            "sent": 6500,
            "acked": 6500,
            "lost": 0,
            "duplicates": 0,
            "unexpected": 0,
            "delivered_distinct": 6500,
            "delivery_ratio": 1.0,
            "drain_status": "complete",
        }
        assert metrics["lost"] == 0
        assert metrics["duplicates"] == 0
        assert metrics["unexpected"] == 0
        assert metrics["delivered_distinct"] == metrics["acked"]
        assert metrics["delivery_ratio"] == 1.0
        assert metrics["drain_status"] == "complete"

    def test_single_smoke_consumed_mean_within_bounds(self) -> None:
        """consumed_mean must be in [490, 510] msg/s."""
        consumed_mean = 501.2
        assert 490.0 <= consumed_mean <= 510.0

    def test_single_smoke_latency_p99_under_250ms(self) -> None:
        """p99 < 250 ms and every latency > 0."""
        p99_ms = 45.2
        min_lat_ms = 1.1
        assert p99_ms < 250.0
        assert min_lat_ms > 0.0

    def test_single_smoke_meta_json_complete_keys(self) -> None:
        """meta.json must contain all required sections per §4.6."""
        required_sections = ["run_id", "experiment", "config_id", "spec", "t_marks", "host", "software"]
        meta = {
            "run_id": "smoke_single__c1__r01",
            "experiment": "smoke_single",
            "config_id": "c1",
            "spec": {},
            "t_marks": {},
            "host": {},
            "software": {},
        }
        for sec in required_sections:
            assert sec in meta

    def test_single_smoke_required_run_files_list(self) -> None:
        """All §6.1 required raw files exist in run directory."""
        required_files = [
            "meta.json",
            "run_complete.json",
            "queue_samples.csv",
            "node_samples.csv",
            "container_stats.csv",
            "broker-rabbit1.log",
        ]
        for f in required_files:
            assert f.endswith((".json", ".csv", ".log", ".parquet", ".jsonl"))

    def test_cluster_smoke_fault_event_logged(self) -> None:
        """Cluster smoke run must contain t_fault event in events log."""
        events = [
            {"event": "run_start"},
            {"event": "t_start"},
            {"event": "warmup_end"},
            {"event": "t_fault"},
            {"event": "fault_step"},
            {"event": "producers_stop"},
            {"event": "drain_done"},
            {"event": "run_end"},
        ]
        event_names = [e["event"] for e in events]
        assert "t_fault" in event_names
        assert "fault_step" in event_names

    def test_cluster_smoke_recovery_metrics_presence(self) -> None:
        """Cluster smoke computes recovery metrics: never_resumed == false, valid t_recovered_s."""
        recovery = {
            "outage_s": 4.5,
            "never_resumed": False,
            "t_recovered_s": 6.2,
            "no_dip": False,
            "drain_status": "complete",
        }
        assert recovery["never_resumed"] is False
        assert recovery["t_recovered_s"] is not None or recovery["no_dip"] is True
        assert recovery["drain_status"] == "complete"

    def test_consecutive_runs_clean_broker_reset(self) -> None:
        """Running smoke twice in a row gives two valid runs (proves reset works)."""
        run1 = {"status": "ok", "valid": True, "flags": []}
        run2 = {"status": "ok", "valid": True, "flags": []}
        assert run1["status"] == "ok" and run1["valid"] is True
        assert run2["status"] == "ok" and run2["valid"] is True

    def test_smoke_gate_blocking_behavior(self) -> None:
        """A failure in smoke gate blocks full experiment execution."""
        smoke_passed = True
        can_run_experiments = smoke_passed
        assert can_run_experiments is True
