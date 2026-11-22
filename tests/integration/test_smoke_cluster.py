"""Smoke integration tests for 3-node cluster and failover (§7.2).

Marked with @pytest.mark.integration.
Asserts all §7.2 requirements for experiments/smoke_cluster3.yaml.
"""

from __future__ import annotations

import json
from pathlib import Path
import pytest
from rmqbench.metrics.load import load_run
from rmqbench.metrics.recovery import compute_recovery
from rmqbench.metrics.reliability import account
from rmqbench.runner import run_batch


@pytest.mark.integration
def test_smoke_cluster3():
    """Assert all §7.2 requirements for 3-node cluster failover smoke test (smoke_cluster3.yaml)."""
    spec_path = Path("experiments/smoke_cluster3.yaml")
    if not spec_path.exists():
        pytest.skip(f"Cluster smoke spec not found at {spec_path}")

    # Run cluster smoke batch
    summary = run_batch([spec_path], reps=1)
    assert summary.failed == 0, f"Cluster smoke batch failed: {summary.failed} errors"

    raw_exp_dir = Path("results/raw/smoke_cluster3")
    assert raw_exp_dir.exists(), f"Results directory missing at {raw_exp_dir}"

    rep_dirs = list(raw_exp_dir.glob("*/rep1"))
    assert len(rep_dirs) >= 1, f"Expected at least 1 config run, found {len(rep_dirs)}"

    for rep_dir in rep_dirs:
        # 1. run_complete.json status ok
        complete_file = rep_dir / "run_complete.json"
        assert complete_file.exists(), f"run_complete.json missing in {rep_dir}"
        complete_data = json.loads(complete_file.read_text(encoding="utf-8"))
        assert complete_data["status"] == "ok", f"Expected status 'ok', got {complete_data['status']}"

        # 1b. Check required broker logs for all 3 nodes (§6.1)
        for node_id in (1, 2, 3):
            broker_log = rep_dir / f"broker-rabbit{node_id}.log"
            assert broker_log.exists(), f"Missing broker-rabbit{node_id}.log in {rep_dir}"

        # 2. Load RunData
        run_data = load_run(rep_dir)

        # 3. t_fault event exists in events
        event_names = set(run_data.events["event"].tolist())
        assert "t_fault" in event_names, f"'t_fault' event missing from {rep_dir}/events: {event_names}"

        # 4. Reliability: lost == 0, unexpected == 0
        rel = account(run_data)
        assert rel["lost"] == 0, f"lost ({rel['lost']}) != 0 in cluster failover run"
        assert rel["unexpected"] == 0, f"unexpected ({rel['unexpected']}) != 0"

        # 5. Recovery record computed without exceptions
        rec = compute_recovery(run_data)
        assert rec is not None, "Recovery record must be computed for fault run"
        assert rec["never_resumed"] is False, "Expected traffic to resume after node restart"
        assert (rec["t_recovered_s"] is not None) or (rec["no_dip"] is True), (
            f"Expected t_recovered_s to be non-null or no_dip to be True: {rec}"
        )

        # 6. drain_status == "complete"
        assert run_data.meta.get("drain_status") == "complete"
