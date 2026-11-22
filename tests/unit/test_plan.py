"""Unit tests for randomized block plan and resume logic (PL1-PL2) per §7.1."""

import json
from pathlib import Path
import pytest
from rmqbench.plan import RunItem, build_plan, pending_items
from rmqbench.spec import ExperimentSpec


def make_test_spec(seed: int = 42) -> ExperimentSpec:
    """Helper to create an ExperimentSpec with 4 configs and 3 reps."""
    d = {
        "name": "plan_test",
        "topology": "single",
        "seed": seed,
        "reps": 3,
        "queue": {
            "type": "classic",
            "count": 1,
            "home_node": "rabbit1",
        },
        "workload": {
            "producers": 1,
            "consumers": 1,
            "rate_total": 1000.0,
            "size_bytes": 1024,
            "confirms": True,
            "persistent": True,
            "ack": "manual",
            "prefetch": 100,
        },
        "phases": {
            "warmup_s": 15.0,
            "duration_s": 60.0,
            "drain_timeout_s": 30.0,
        },
        "grid": {
            "queue.type": ["classic", "quorum"],
            "workload.rate_total": [500.0, 1000.0],
        },
    }
    return ExperimentSpec.model_validate(d)


def test_pl1_randomized_block_determinism_and_coverage():
    """PL1: same seed twice gives identical order; each block contains every config once; different seeds differ."""
    spec_a = make_test_spec(seed=42)
    spec_b = make_test_spec(seed=42)
    spec_c = make_test_spec(seed=999)

    plan_a = build_plan(spec_a, env=None, reps=3)
    plan_b = build_plan(spec_b, env=None, reps=3)
    plan_c = build_plan(spec_c, env=None, reps=3)

    # 4 configs * 3 reps = 12 items
    assert len(plan_a) == 12
    assert len(plan_b) == 12
    assert len(plan_c) == 12

    # Determinism: identical plan for same seed
    assert [item.run_id for item in plan_a] == [item.run_id for item in plan_b]
    assert [item.config.config_id for item in plan_a] == [item.config.config_id for item in plan_b]

    # Every block (rep) contains each config exactly once
    distinct_config_ids = {item.config.config_id for item in plan_a}
    assert len(distinct_config_ids) == 4

    for rep in [1, 2, 3]:
        rep_items = [item for item in plan_a if item.rep == rep]
        assert len(rep_items) == 4
        rep_config_ids = [item.config.config_id for item in rep_items]
        assert set(rep_config_ids) == distinct_config_ids
        assert len(rep_config_ids) == len(set(rep_config_ids)), f"Config duplicated within rep {rep}"

    # Different seeds should produce different ordering
    order_a = [item.config.config_id for item in plan_a]
    order_c = [item.config.config_id for item in plan_c]
    assert order_a != order_c, "Different seeds should produce different permutation orders"


def test_pl2_pending_items_filtering(tmp_path: Path):
    """PL2: a directory tree with run_complete.json for 3 items -> pending_items excludes exactly those 3."""
    spec = make_test_spec(seed=42)
    plan = build_plan(spec, env=None, reps=3)
    assert len(plan) == 12

    # Mark 3 specific items as completed
    completed_items = plan[:3]
    for item in completed_items:
        # Expected path per §6.1 / §2.6: results_dir / <exp> / <config_id> / rep<k> / run_complete.json
        run_dir = tmp_path / item.experiment / item.config.config_id / f"rep{item.rep}"
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "run_complete.json").write_text(
            json.dumps({"status": "ok", "flags": []}),
            encoding="utf-8",
        )

    pending = pending_items(plan, tmp_path)
    assert len(pending) == 9

    pending_ids = {item.run_id for item in pending}
    completed_ids = {item.run_id for item in completed_items}

    # Verify none of the completed items are in pending
    assert pending_ids.isdisjoint(completed_ids)
    # Verify exactly all other 9 items remain
    expected_pending_ids = {item.run_id for item in plan[3:]}
    assert pending_ids == expected_pending_ids
