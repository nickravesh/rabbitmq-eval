"""Tier 1 E2E tests for Features 16–19: Spec Validation, Planning, Resumption, and PerfTest."""

from __future__ import annotations

import json
from pathlib import Path
import pytest
from typer.testing import CliRunner

from rmqbench.cli import app
from rmqbench.perftest import parse_perftest_output
from rmqbench.plan import build_plan, pending_items, write_plan
from rmqbench.spec import (
    ExperimentSpec,
    FaultSpec,
    FaultStep,
    PhasesSpec,
    QueueSpec,
    WorkloadSpec,
    expand_grid,
    load_spec,
    validate_spec,
)

pytestmark = pytest.mark.e2e


def test_load_spec_smoke_single() -> None:
    """Feature 16: load_spec loads experiments/smoke_single.yaml into ExperimentSpec."""
    spec = load_spec("experiments/smoke_single.yaml")
    assert spec.name == "smoke_single"
    assert spec.topology == "single"
    assert spec.workload.rate_total == 500.0


def test_validate_spec_smoke_single_valid() -> None:
    """Feature 16: validate_spec confirms experiments/smoke_single.yaml is fully valid."""
    spec = load_spec("experiments/smoke_single.yaml")
    errs = validate_spec(spec)
    assert errs == []


def test_load_spec_smoke_cluster3() -> None:
    """Feature 16: load_spec loads experiments/smoke_cluster3.yaml."""
    spec = load_spec("experiments/smoke_cluster3.yaml")
    assert spec.name == "smoke_cluster3"
    assert spec.topology == "cluster3"
    assert spec.fault is not None


def test_validate_spec_smoke_cluster3_valid() -> None:
    """Feature 16: validate_spec confirms experiments/smoke_cluster3.yaml is fully valid."""
    spec = load_spec("experiments/smoke_cluster3.yaml")
    errs = validate_spec(spec)
    assert errs == []


def test_validate_spec_catches_quorum_transient() -> None:
    """Feature 16: Quorum queue with persistent: false is rejected per §2.4."""
    spec = ExperimentSpec(
        name="invalid_quorum",
        topology="single",
        queue=QueueSpec(type="quorum"),
        workload=WorkloadSpec(persistent=False),
        phases=PhasesSpec(duration_s=10.0),
    )
    errs = validate_spec(spec)
    assert any("quorum" in e.lower() and "persistent" in e.lower() for e in errs)


def test_validate_spec_catches_fault_with_duration() -> None:
    """Feature 16: Fault spec specifying duration_s instead of pre/post_fault is rejected."""
    spec = ExperimentSpec(
        name="invalid_fault",
        topology="single",
        queue=QueueSpec(type="classic"),
        workload=WorkloadSpec(),
        phases=PhasesSpec(duration_s=30.0, pre_fault_s=10.0, post_fault_s=20.0),
        fault=FaultSpec(steps=[FaultStep(at_s=0.0, action="kill", target="rabbit1")]),
    )
    errs = validate_spec(spec)
    assert any("duration_s is forbidden when fault is present" in e for e in errs)


def test_validate_spec_catches_single_topology_rabbit2() -> None:
    """Feature 16: Targeting non-existent rabbit2 on single-node topology is rejected."""
    spec = ExperimentSpec(
        name="invalid_target",
        topology="single",
        queue=QueueSpec(type="classic"),
        workload=WorkloadSpec(),
        phases=PhasesSpec(pre_fault_s=10.0, post_fault_s=20.0),
        fault=FaultSpec(steps=[FaultStep(at_s=0.0, action="kill", target="rabbit2")]),
    )
    errs = validate_spec(spec)
    assert any("rabbit2" in e for e in errs)


def test_validate_spec_catches_small_message_size() -> None:
    """Feature 16: Message size < 64 bytes is rejected."""
    spec = ExperimentSpec(
        name="invalid_size",
        topology="single",
        queue=QueueSpec(type="classic"),
        workload=WorkloadSpec(size_bytes=32),
        phases=PhasesSpec(duration_s=10.0),
    )
    errs = validate_spec(spec)
    assert any("size_bytes" in e for e in errs)


def test_expand_grid_cartesian_configs() -> None:
    """Feature 16: expand_grid performs Cartesian product of grid dimensions."""
    spec = ExperimentSpec(
        name="grid_test",
        topology="single",
        queue=QueueSpec(type="classic"),
        workload=WorkloadSpec(rate_total=1000.0),
        phases=PhasesSpec(duration_s=10.0),
        grid={
            "queue.type": ["classic", "quorum"],
            "workload.rate_total": [500.0, 1000.0],
        },
    )
    configs = expand_grid(spec)
    assert len(configs) == 4
    config_ids = [c.config_id for c in configs]
    assert len(set(config_ids)) == 4


def test_expand_grid_rate_scale_half() -> None:
    """Feature 16: expand_grid with rate_scale=0.5 scales rate_total proportionally."""
    spec = ExperimentSpec(
        name="scale_test",
        topology="single",
        queue=QueueSpec(type="classic"),
        workload=WorkloadSpec(rate_total=1000.0),
        phases=PhasesSpec(duration_s=10.0),
        grid={"workload.rate_total": [600.0, 1200.0]},
    )
    configs = expand_grid(spec, rate_scale=0.5)
    rates = {c.workload.rate_total for c in configs}
    assert rates == {300.0, 600.0}


def test_build_plan_randomized_blocks() -> None:
    """Feature 16: build_plan generates randomized complete block design."""
    spec = load_spec("experiments/smoke_single.yaml")
    plan = build_plan(spec, reps=3)
    # smoke_single has 2 configs (classic, quorum) * 3 reps = 6 items
    assert len(plan) == 6
    for r in (1, 2, 3):
        rep_items = [item for item in plan if item.rep == r]
        assert len(rep_items) == 2
        # Both configs present in each block
        types = {item.config.queue.type for item in rep_items}
        assert types == {"classic", "quorum"}


def test_build_plan_deterministic_seed() -> None:
    """Feature 16: Identical seed produces bit-identical plan ordering."""
    spec = load_spec("experiments/smoke_single.yaml")
    p1 = build_plan(spec, reps=3)
    p2 = build_plan(spec, reps=3)
    assert [i.run_id for i in p1] == [i.run_id for i in p2]


def test_pending_items_filters_completed_runs(tmp_path: Path) -> None:
    """Feature 17: pending_items skips items where run_complete.json exists (§7.7)."""
    spec = load_spec("experiments/smoke_single.yaml")
    plan = build_plan(spec, reps=2)
    assert len(plan) == 4

    # Mark first item complete
    c_item = plan[0]
    run_dir = tmp_path / c_item.experiment / c_item.config.config_id / f"rep{c_item.rep}"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "run_complete.json").write_text(json.dumps({"status": "ok"}), encoding="utf-8")

    pending = pending_items(plan, tmp_path)
    assert len(pending) == 3
    assert c_item.run_id not in [p.run_id for p in pending]


def test_write_plan_serializes_json(tmp_path: Path) -> None:
    """Feature 16: write_plan outputs JSON representation of planned run items."""
    spec = load_spec("experiments/smoke_single.yaml")
    plan = build_plan(spec, reps=1)
    plan_file = tmp_path / "plan.json"
    write_plan(plan, plan_file)

    assert plan_file.exists()
    data = json.loads(plan_file.read_text(encoding="utf-8"))
    assert len(data) == 2
    assert "run_id" in data[0]


def test_perftest_parser_sample_fixture() -> None:
    """Feature 19: PerfTest parser extracts timeseries from fixture sample."""
    sample_text = Path("tests/fixtures/perftest_2.26.0_sample.txt").read_text(encoding="utf-8")
    df = parse_perftest_output(sample_text)
    assert len(df) == 20  # real 20-s capture of perf-test 2.26.0
    assert df["t_s"].iloc[0] == 1.0
    assert df["send_rate"].iloc[0] == 2002.0


def test_perftest_parser_columns() -> None:
    """Feature 19: PerfTest parsed DataFrame contains required columns per §6.1."""
    sample_text = Path("tests/fixtures/perftest_2.26.0_sample.txt").read_text(encoding="utf-8")
    df = parse_perftest_output(sample_text)
    expected_cols = ["t_s", "send_rate", "recv_rate", "lat_min_us", "lat_median_us", "lat_p75_us", "lat_p95_us", "lat_p99_us"]
    for col in expected_cols:
        assert col in df.columns, f"Missing PerfTest column {col}"


def test_cli_validate_spec_command() -> None:
    """Feature 16: CLI command validate-spec executes against real spec."""
    runner = CliRunner()
    res = runner.invoke(app, ["validate-spec", "experiments/smoke_single.yaml"])
    assert res.exit_code == 0
    assert "VALID" in res.stdout


def test_cli_plan_command() -> None:
    """Feature 16: CLI command plan executes against real spec."""
    runner = CliRunner()
    res = runner.invoke(app, ["plan", "experiments/smoke_single.yaml", "--reps", "2"])
    assert res.exit_code == 0
    assert "smoke_single" in res.stdout
    assert "4 total runs" in res.stdout
