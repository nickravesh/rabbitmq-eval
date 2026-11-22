"""Unit tests for spec validation and grid expansion (S1-S4) per §7.1."""

import pytest
from pydantic import ValidationError
from rmqbench.spec import (
    ExperimentSpec,
    FaultSpec,
    FaultStep,
    PhasesSpec,
    QueueSpec,
    RunConfig,
    WorkloadSpec,
    expand_grid,
    validate_spec,
)


def make_valid_spec_dict() -> dict:
    """Return a clean, fully valid baseline spec dict."""
    return {
        "name": "baseline_test",
        "topology": "single",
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
    }


def test_s1_unknown_key_raises_validation_error():
    """S1: unknown key anywhere triggers validation error (extra="forbid")."""
    # Top-level unknown key
    d1 = make_valid_spec_dict()
    d1["unexpected_top_key"] = "forbidden"
    with pytest.raises(ValidationError):
        ExperimentSpec.model_validate(d1)

    # Nested unknown key in workload
    d2 = make_valid_spec_dict()
    d2["workload"]["unknown_knob"] = 123
    with pytest.raises(ValidationError):
        ExperimentSpec.model_validate(d2)

    # Nested unknown key in queue
    d3 = make_valid_spec_dict()
    d3["queue"]["extra_param"] = True
    with pytest.raises(ValidationError):
        ExperimentSpec.model_validate(d3)

    # Nested unknown key in phases
    d4 = make_valid_spec_dict()
    d4["phases"]["fake_timeout"] = 5
    with pytest.raises(ValidationError):
        ExperimentSpec.model_validate(d4)


def test_s2_validation_rules_one_error_each():
    """S2: Test each of the five validation rule violations."""
    # 1. Quorum + persistent: false
    d1 = make_valid_spec_dict()
    d1["queue"]["type"] = "quorum"
    d1["workload"]["persistent"] = False
    spec1 = ExperimentSpec.model_validate(d1)
    errs1 = validate_spec(spec1, env=None)
    assert any("quorum" in e.lower() and "persistent" in e.lower() for e in errs1), f"Expected persistent/quorum error: {errs1}"

    # 2. Fault present + duration_s present (phases with fault requires pre_fault_s & post_fault_s, forbids duration_s)
    d2 = make_valid_spec_dict()
    d2["fault"] = {
        "trigger": "auto",
        "steps": [{"at_s": 0.0, "action": "kill", "target": "rabbit1"}],
    }
    d2["phases"] = {
        "warmup_s": 15.0,
        "duration_s": 60.0,  # forbidden when fault is present
        "pre_fault_s": 20.0,
        "post_fault_s": 40.0,
        "drain_timeout_s": 30.0,
    }
    spec2 = ExperimentSpec.model_validate(d2)
    errs2 = validate_spec(spec2, env=None)
    assert any("duration_s" in e.lower() and "fault" in e.lower() for e in errs2), f"Expected fault/duration error: {errs2}"

    # 3. No fault + no duration_s
    d3 = make_valid_spec_dict()
    d3["phases"] = {
        "warmup_s": 15.0,
        "duration_s": None,
        "drain_timeout_s": 30.0,
    }
    # Either pydantic rejects None or validate_spec rejects missing duration_s
    try:
        spec3 = ExperimentSpec.model_validate(d3)
        errs3 = validate_spec(spec3, env=None)
        assert any("duration_s" in e.lower() for e in errs3), f"Expected missing duration error: {errs3}"
    except ValidationError:
        pass  # Schema validation caught it

    # 4. rabbit2 step on topology: single
    d4 = make_valid_spec_dict()
    d4["topology"] = "single"
    d4["fault"] = {
        "trigger": "auto",
        "steps": [{"at_s": 0.0, "action": "kill", "target": "rabbit2"}],
    }
    d4["phases"] = {
        "warmup_s": 15.0,
        "pre_fault_s": 20.0,
        "post_fault_s": 40.0,
        "drain_timeout_s": 30.0,
    }
    spec4 = ExperimentSpec.model_validate(d4)
    errs4 = validate_spec(spec4, env=None)
    assert any("rabbit2" in e.lower() for e in errs4), f"Expected rabbit2 on single topology error: {errs4}"

    # 5. size_bytes: 32 (< 64)
    d5 = make_valid_spec_dict()
    d5["workload"]["size_bytes"] = 32
    try:
        spec5 = ExperimentSpec.model_validate(d5)
        errs5 = validate_spec(spec5, env=None)
        assert any("size_bytes" in e.lower() or "64" in e.lower() for e in errs5), f"Expected size_bytes < 64 error: {errs5}"
    except ValidationError:
        pass  # Pydantic field constraint caught it


def test_s3_grid_expansion_and_rate_scale():
    """S3: grid {queue.type: [classic, quorum], workload.rate_total: [500, 1000]} -> 4 configs.

    Distinct config_ids; identical specs give identical ids; RATE_SCALE=0.5 halves rate_total.
    """
    d = make_valid_spec_dict()
    d["grid"] = {
        "queue.type": ["classic", "quorum"],
        "workload.rate_total": [500.0, 1000.0],
    }
    spec = ExperimentSpec.model_validate(d)

    # Normal expansion (rate_scale = 1.0)
    configs = expand_grid(spec, rate_scale=1.0)
    assert len(configs) == 4

    config_ids = [c.config_id for c in configs]
    assert len(set(config_ids)) == 4, f"All 4 config_ids must be distinct: {config_ids}"

    # Identical spec must give identical config_ids
    configs_repeat = expand_grid(spec, rate_scale=1.0)
    assert [c.config_id for c in configs_repeat] == config_ids

    # RATE_SCALE=0.5 halves rate_total
    scaled_configs = expand_grid(spec, rate_scale=0.5)
    assert len(scaled_configs) == 4
    rates = {c.workload.rate_total for c in scaled_configs}
    assert rates == {250.0, 500.0}, f"Expected scaled rates {250.0, 500.0}, got {rates}"


def test_s4_exclude_on_e1_grid():
    """S4: exclude: [{queue.type: quorum, workload.persistent: false}] on E1 grid -> 12 configs."""
    d = make_valid_spec_dict()
    d["grid"] = {
        "queue.type": ["classic", "quorum"],
        "workload.persistent": [True, False],
        "workload.size_bytes": [128, 1024, 16384, 131072],
    }
    d["exclude"] = [
        {"queue.type": "quorum", "workload.persistent": False},
    ]
    spec = ExperimentSpec.model_validate(d)

    configs = expand_grid(spec, rate_scale=1.0)
    assert len(configs) == 12, f"Expected 12 configs after exclusion, got {len(configs)}"

    # Ensure no quorum + transient config exists
    for c in configs:
        if c.queue.type == "quorum":
            assert c.workload.persistent is True, "Quorum with transient should have been excluded"
