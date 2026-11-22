"""Experiment specification models, validation, and grid expansion."""

from __future__ import annotations

import copy
import hashlib
import itertools
from pathlib import Path
from typing import Any, Literal
from pydantic import BaseModel, ConfigDict, Field
import yaml


class QueueSpec(BaseModel):
    """Specification of broker queue topology."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["classic", "quorum"] = "classic"
    count: int = 1
    home_node: str = "rabbit1"


class WorkloadSpec(BaseModel):
    """Specification of publisher and consumer workload."""

    model_config = ConfigDict(extra="forbid")

    producers: int = 1
    consumers: int = 1
    rate_total: float = 1000.0
    size_bytes: int = 1024
    confirms: bool = True
    persistent: bool = True
    ack: Literal["manual", "auto"] = "manual"
    prefetch: int = 100
    max_inflight: int = 500
    burst_factor: float | None = None
    burst_at_s: float | None = None
    burst_duration_s: float | None = None


class PhasesSpec(BaseModel):
    """Timing phases for experiment run."""

    model_config = ConfigDict(extra="forbid")

    warmup_s: float = 15.0
    duration_s: float | None = None
    pre_fault_s: float | None = None
    post_fault_s: float | None = None
    drain_timeout_s: float = 30.0


class FaultStep(BaseModel):
    """Single fault injection step."""

    model_config = ConfigDict(extra="forbid")

    at_s: float = 0.0
    action: str = "kill"
    target: str = "rabbit1"
    duration_s: float | None = None
    toxicity: float | None = None
    latency_ms: int | None = None
    rate_limit_bytes_per_s: int | None = None
    limit_bytes: int | None = None


class FaultSpec(BaseModel):
    """Fault injection specification."""

    model_config = ConfigDict(extra="forbid")

    trigger: Literal["auto", "manual"] = "auto"
    steps: list[FaultStep] = Field(default_factory=list)


class SustainSpec(BaseModel):
    """Rules defining sustainable throughput per §5.1."""

    model_config = ConfigDict(extra="forbid")

    consumed_ratio_min: float = 0.95
    depth_growth_max: float = 0.02
    p99_max_ms: float = 1000.0
    error_ratio_max: float = 0.001


class RunConfig(BaseModel):
    """Concrete resolved single-run configuration."""

    model_config = ConfigDict(extra="forbid")

    config_id: str
    label: str = ""
    topology: str = "single"
    queue: QueueSpec
    workload: WorkloadSpec
    phases: PhasesSpec
    fault: FaultSpec | None = None


class ExperimentSpec(BaseModel):
    """Full experiment specification loaded from YAML."""

    model_config = ConfigDict(extra="forbid")

    name: str = ""
    topology: Literal["single", "cluster3"] = "single"
    queue: QueueSpec
    workload: WorkloadSpec
    phases: PhasesSpec
    fault: FaultSpec | None = None
    grid: dict[str, list[Any]] | None = None
    exclude: list[dict[str, Any]] | None = None
    seed: int = 42
    reps: int = 3
    description: str = ""


def validate_spec(spec: ExperimentSpec, env: Any = None) -> list[str]:
    """Validate semantic constraints on ExperimentSpec per §4.1 and §7.1 S2."""
    errors: list[str] = []

    # 1. Quorum queues require persistent: true
    if spec.queue.type == "quorum" and not spec.workload.persistent:
        errors.append("Quorum queues require persistent: true")

    # 2. Fault timing vs duration_s
    if spec.fault is not None and len(spec.fault.steps) > 0:
        if spec.phases.duration_s is not None:
            errors.append(
                "duration_s is forbidden when fault is present; use pre_fault_s and post_fault_s"
            )
        if spec.phases.pre_fault_s is None or spec.phases.post_fault_s is None:
            errors.append("phases with fault requires pre_fault_s and post_fault_s")
    else:
        if spec.phases.duration_s is None:
            errors.append("duration_s required when no fault is present")

    # 3. Topology: single forbids multi-node targets like rabbit2 or rabbit3
    if spec.topology == "single" and spec.fault:
        for step in spec.fault.steps:
            if "rabbit2" in step.target or "rabbit3" in step.target:
                errors.append(
                    f"Target '{step.target}' invalid for single topology (only rabbit1 exists)"
                )

    # 4. Message size minimum 64 bytes
    if spec.workload.size_bytes < 64:
        errors.append(f"size_bytes {spec.workload.size_bytes} must be >= 64")

    return errors


def _get_nested_val(cfg_dict: dict[str, Any], key_path: str) -> Any:
    """Retrieve dot-separated path from nested dictionary."""
    parts = key_path.split(".")
    curr: Any = cfg_dict
    for p in parts:
        if isinstance(curr, dict) and p in curr:
            curr = curr[p]
        else:
            return None
    return curr


def _set_nested_val(cfg_dict: dict[str, Any], key_path: str, val: Any) -> None:
    """Set dot-separated path in nested dictionary."""
    parts = key_path.split(".")
    curr = cfg_dict
    for p in parts[:-1]:
        curr = curr.setdefault(p, {})
    curr[parts[-1]] = val


def expand_grid(spec: ExperimentSpec, rate_scale: float = 1.0) -> list[RunConfig]:
    """Expand grid parameters into list of distinct RunConfig objects."""
    base_dict = spec.model_dump()
    grid = spec.grid or {}

    keys = list(grid.keys())
    value_lists = [grid[k] for k in keys]

    configs: list[RunConfig] = []
    combo_idx = 0

    if not keys:
        combinations = [()]
    else:
        combinations = list(itertools.product(*value_lists))

    for combo in combinations:
        cfg_dict = copy.deepcopy(base_dict)
        cfg_dict.pop("grid", None)
        cfg_dict.pop("exclude", None)
        cfg_dict.pop("seed", None)
        cfg_dict.pop("reps", None)
        cfg_dict.pop("name", None)
        cfg_dict.pop("description", None)

        for k, v in zip(keys, combo):
            _set_nested_val(cfg_dict, k, v)

        # Check exclusion rules
        if spec.exclude:
            excluded = False
            for excl in spec.exclude:
                if all(_get_nested_val(cfg_dict, ek) == ev for ek, ev in excl.items()):
                    excluded = True
                    break
            if excluded:
                continue

        # Apply rate scale
        orig_rate = float(cfg_dict["workload"]["rate_total"])
        cfg_dict["workload"]["rate_total"] = orig_rate * rate_scale

        # Generate deterministic config_id based on parameters
        combo_str = "_".join(f"{k}={_get_nested_val(cfg_dict, k)}" for k in sorted(keys))
        if not combo_str:
            combo_str = "default"
        sig = hashlib.sha256(combo_str.encode("utf-8")).hexdigest()[:8]
        cfg_dict["config_id"] = f"c{combo_idx+1:02d}_{sig}"
        cfg_dict["label"] = f"{cfg_dict['queue']['type']}-{int(cfg_dict['workload']['rate_total'])}"

        configs.append(RunConfig.model_validate(cfg_dict))
        combo_idx += 1

    return configs


def load_spec(path: Path | str) -> ExperimentSpec:
    """Load ExperimentSpec from YAML file."""
    p = Path(path)
    with p.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return ExperimentSpec.model_validate(data)
