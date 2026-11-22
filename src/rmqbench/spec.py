"""Experiment specification models, validation, and grid expansion."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal
from pydantic import BaseModel, ConfigDict, Field
import yaml

from rmqbench.grid import expand_grid, _get_nested_val, _set_nested_val


class NetworkSpec(BaseModel):
    """Specification of network configuration."""

    model_config = ConfigDict(extra="forbid")

    toxiproxy: bool = False


class QueueSpec(BaseModel):
    """Specification of broker queue topology."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["classic", "quorum"] = "classic"
    count: int = 1
    home_node: str = "rabbit1"
    delivery_limit: int = 20


class BurstSpec(BaseModel):
    """Specification of traffic burst profile."""

    model_config = ConfigDict(extra="forbid")

    factor: float = 5.0
    at_s: float = 30.0
    duration_s: float = 10.0


class RampSpec(BaseModel):
    """Specification of traffic ramp profile."""

    model_config = ConfigDict(extra="forbid")

    from_rate: float = 500.0
    to_rate: float = 12000.0
    duration_s: float = 60.0


class ClientNodesSpec(BaseModel):
    """Specification of client-to-broker node assignment."""

    model_config = ConfigDict(extra="forbid")

    producers: list[str] = Field(default_factory=lambda: ["rabbit1"])
    consumers: list[str] = Field(default_factory=lambda: ["rabbit1"])


class WorkloadSpec(BaseModel):
    """Specification of publisher and consumer workload."""

    model_config = ConfigDict(extra="forbid")

    producers: int = 1
    consumers: int = 1
    rate_total: float = 1000.0
    size_bytes: int = 1024
    pattern: Literal["steady", "burst", "ramp"] = "steady"
    burst: BurstSpec | None = None
    ramp: RampSpec | None = None
    confirms: bool = True
    persistent: bool = True
    max_inflight: int = 2000
    confirm_timeout_s: float = 10.0
    prefetch: int = 100
    ack: Literal["manual", "auto"] = "manual"
    processing_ms: float = 0.0
    heartbeat_s: int = 5
    client_nodes: ClientNodesSpec | None = None
    allow_client_limited: bool = False
    # Backwards compatibility fields for tests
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
    toxic: dict[str, Any] | None = None
    value: Any | None = None


class FaultSpec(BaseModel):
    """Fault injection specification."""

    model_config = ConfigDict(extra="forbid")

    name: str = ""
    trigger: Literal["auto", "manual"] = "auto"
    steps: list[FaultStep] = Field(default_factory=list)


class SustainSpec(BaseModel):
    """Rules defining sustainable throughput per §5.1."""

    model_config = ConfigDict(extra="forbid")

    consumed_ratio_min: float = 0.95
    depth_growth_max: float = 0.02
    p99_max_ms: float = 1000.0
    error_ratio_max: float = 0.001
    majority: float = 0.5


class PerfTestSpec(BaseModel):
    """Configuration for RabbitMQ PerfTest tool execution."""

    model_config = ConfigDict(extra="forbid")

    producers: int = 2
    consumers: int = 2
    confirm_pending: int = 500
    prefetch: int = 200
    ack: Literal["manual", "auto"] = "manual"
    time_s: float = 75.0
    extra_args: list[str] = Field(default_factory=list)


class RunConfig(BaseModel):
    """Concrete resolved single-run configuration."""

    model_config = ConfigDict(extra="forbid")

    config_id: str
    label: str = ""
    topology: str = "single"
    tool: Literal["harness", "perftest"] = "harness"
    queue: QueueSpec
    workload: WorkloadSpec
    phases: PhasesSpec
    fault: FaultSpec | None = None
    sustain: SustainSpec | None = None
    perftest: PerfTestSpec | None = None
    network: NetworkSpec = Field(default_factory=NetworkSpec)
    cooldown_s: float = 10.0
    variant_name: str = ""


class ExperimentSpec(BaseModel):
    """Full experiment specification loaded from YAML."""

    model_config = ConfigDict(extra="forbid")

    name: str = ""
    description: str = ""
    tool: Literal["harness", "perftest"] = "harness"
    topology: Literal["single", "cluster3"] = "single"
    core: bool = True
    reps: int = 3
    seed: int = 20261121
    cooldown_s: float = 10.0
    network: NetworkSpec = Field(default_factory=NetworkSpec)
    queue: QueueSpec
    workload: WorkloadSpec
    phases: PhasesSpec
    fault: FaultSpec | None = None
    sustain: SustainSpec | None = None
    perftest: PerfTestSpec | None = None
    grid: dict[str, list[Any]] | None = None
    exclude: list[dict[str, Any]] | None = None
    label: str = ""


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

    # 5. PerfTest requirements
    if spec.tool == "perftest":
        if spec.perftest is None:
            errors.append("perftest specification block required when tool is perftest")
        if spec.queue.type == "quorum" and not spec.workload.persistent:
            errors.append("perftest with quorum queue requires persistent: true")

    # 6. rate_total >= producers
    if spec.workload.rate_total < spec.workload.producers:
        errors.append(
            f"rate_total ({spec.workload.rate_total}) must be >= producers ({spec.workload.producers})"
        )

    # 7. Calibration cap check (if env provides calibration info)
    if env is not None and hasattr(env, "calibration_cap") and env.calibration_cap:
        if not spec.workload.allow_client_limited and spec.workload.rate_total > env.calibration_cap:
            errors.append(
                f"rate_total ({spec.workload.rate_total}) exceeds calibration cap ({env.calibration_cap})"
            )

    return errors


def load_spec(path: Path | str) -> ExperimentSpec:
    """Load ExperimentSpec from YAML file."""
    p = Path(path)
    with p.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return ExperimentSpec.model_validate(data)
