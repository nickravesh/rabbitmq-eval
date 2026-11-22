"""Smoke integration tests for single-node broker (§7.2).

Marked with @pytest.mark.integration.
Asserts all §7.2 requirements for experiments/smoke_single.yaml across both classic and quorum queues.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import pandas as pd
import pytest
from rmqbench.metrics.load import load_run
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.metrics.throughput import steady_throughput
from rmqbench.metrics.latency import latency_stats
from rmqbench.runner import run_batch

# Every key of §4.6
REQUIRED_META_KEYS = {
    "schema_version", "run_id", "experiment", "config_id", "label", "rep", "order_in_plan", "plan_seed",
    "spec_path", "spec_sha256", "config", "status", "flags", "drain_status", "timing", "software", "images",
    "host", "resources", "broker", "clock", "calibration", "workers",
}


@pytest.mark.integration
def test_smoke_single_node(tmp_path: Path):
    """Assert all §7.2 requirements for single-node smoke test (smoke_single.yaml)."""
    spec_path = Path("experiments/smoke_single.yaml")
    if not spec_path.exists():
        pytest.skip(f"Smoke spec not found at {spec_path}")

    # Compute expected spec_sha256
    expected_spec_sha256 = hashlib.sha256(spec_path.read_bytes()).hexdigest()

    # Run smoke_single batch with reps=2 to verify broker reset across consecutive runs
    summary = run_batch([spec_path], reps=2)
    assert summary.failed == 0, f"Smoke batch failed with {summary.failed} failures"

    # Verify resumption: invoking run_batch again skips all completed runs
    summary_resume = run_batch([spec_path], reps=2)
    assert summary_resume.failed == 0
    assert summary_resume.skipped == 4, f"Expected 4 skipped runs on resumption, got {summary_resume.skipped}"

    raw_exp_dir = Path("results/raw/smoke_single")
    assert raw_exp_dir.exists(), f"Expected results directory at {raw_exp_dir}"

    # Find all rep directories for smoke_single across both rep1 and rep2
    rep_dirs = list(raw_exp_dir.glob("*/rep*"))
    assert len(rep_dirs) == 4, f"Expected 4 runs (2 configs x 2 reps), found {len(rep_dirs)}"

    for rep_dir in rep_dirs:
        # 1. run_complete.json status ok, flags empty, valid = true
        complete_file = rep_dir / "run_complete.json"
        assert complete_file.exists(), f"run_complete.json missing in {rep_dir}"
        complete_data = json.loads(complete_file.read_text(encoding="utf-8"))
        assert complete_data["status"] == "ok", f"Expected status 'ok', got {complete_data['status']}"
        assert complete_data["flags"] == [], f"Expected flags empty, got {complete_data['flags']}"

        # 2. File layout of §6.1
        expected_files = [
            "meta.json",
            "run_complete.json",
            "events-orchestrator.jsonl",
            "events-producer0.jsonl",
            "events-consumer0.jsonl",
            "producer-0.parquet",
            "consumer-0.part0.parquet",
            "worker_stats-producer0.csv",
            "worker_stats-consumer0.csv",
            "queue_samples.csv",
            "node_samples.csv",
            "container_stats.csv",
            "broker-rabbit1.log",
        ]
        for fname in expected_files:
            assert (rep_dir / fname).exists(), f"Required §6.1 file missing: {fname} in {rep_dir}"
        assert complete_data["valid"] is True

        # 3. meta.json contents and spec_sha256
        meta_file = rep_dir / "meta.json"
        meta_data = json.loads(meta_file.read_text(encoding="utf-8"))
        for key in REQUIRED_META_KEYS:
            assert key in meta_data, f"meta.json missing key '{key}' in {rep_dir}"
        assert meta_data["spec_sha256"] == expected_spec_sha256
        assert meta_data["software"]["git_commit"], "git commit not recorded"

        # 4. Load RunData
        run_data = load_run(rep_dir)

        # 5. queue_samples.csv has >= 10 ok rows
        ok_queue_samples = run_data.queue[run_data.queue["ok"].astype(str) == "True"]
        assert len(ok_queue_samples) >= 10, f"Expected >= 10 ok queue samples, got {len(ok_queue_samples)}"

        # 6. Reliability accounting
        rel = account(run_data)
        # sent within 2% of 500 * 13 = 6500 ([6370, 6630])
        expected_sent = 500 * 13
        assert expected_sent * 0.98 <= rel["sent"] <= expected_sent * 1.02, (
            f"sent ({rel['sent']}) not within 2% of {expected_sent}"
        )
        assert rel["acked"] == rel["sent"], f"acked ({rel['acked']}) != sent ({rel['sent']})"
        assert rel["nacked"] == 0
        assert rel["unknown"] == 0
        assert rel["returned"] == 0
        assert rel["lost"] == 0
        assert rel["duplicates"] == 0
        assert rel["unexpected"] == 0
        assert rel["delivered_distinct"] == rel["acked"]
        assert rel["delivery_ratio"] == 1.0
        assert meta_data.get("drain_status") == "complete"

        # 7. Throughput: consumed_mean in [490, 510]
        tp = steady_throughput(run_data)
        assert 490.0 <= tp["consumed_mean"] <= 510.0, (
            f"consumed_mean ({tp['consumed_mean']}) not in [490, 510]"
        )

        # 8. Latency: p99 < 250 ms and every latency > 0
        lat = latency_stats(run_data)
        assert lat["p99"] is not None and lat["p99"] < 250.0, f"p99 ({lat['p99']}) not < 250 ms"
        assert lat["min"] is not None and lat["min"] > 0.0, f"non-positive latency: {lat['min']}"
