"""Tier 2 Boundary Value Analysis (BVA) for Faults, Target Resolution, and Injector."""

from __future__ import annotations

import pytest

from rmqbench.environment import BrokerEnvironment
from rmqbench.faults.injector import FaultInjector, FaultStep
from rmqbench.spec import (
    ExperimentSpec,
    FaultSpec,
    PhasesSpec,
    QueueSpec,
    WorkloadSpec,
    validate_spec,
)

pytestmark = pytest.mark.e2e


def test_bva_fault_at_s_zero() -> None:
    """BVA: at_s = 0.0 triggers fault immediately at start of fault window."""
    step = FaultStep(at_s=0.0, action="kill", target="rabbit1")
    injector = FaultInjector()
    res = injector.execute_step(step)
    assert res["at_s"] == 0.0
    assert res["action"] == "kill"


def test_bva_fault_at_s_fractional_1ms() -> None:
    """BVA: at_s = 0.001 (1ms fractional timing)."""
    step = FaultStep(at_s=0.001, action="pause", target="home", duration_s=1.0)
    injector = FaultInjector()
    res = injector.execute_step(step)
    assert res["at_s"] == 0.001


def test_bva_fault_at_s_large_1000s() -> None:
    """BVA: at_s = 1000.0 (large elapsed time)."""
    step = FaultStep(at_s=1000.0, action="kill", target="rabbit1")
    injector = FaultInjector()
    res = injector.execute_step(step)
    assert res["at_s"] == 1000.0


def test_bva_fault_duration_zero() -> None:
    """BVA: duration_s = 0.0 (instantaneous action)."""
    step = FaultStep(at_s=10.0, action="stop", target="rabbit1", duration_s=0.0)
    assert step.duration_s == 0.0


def test_bva_fault_duration_fractional() -> None:
    """BVA: duration_s = 0.1 (100 ms transient pause)."""
    step = FaultStep(at_s=5.0, action="pause", target="home", duration_s=0.1)
    assert step.duration_s == 0.1


def test_bva_fault_duration_long_60s() -> None:
    """BVA: duration_s = 60.0 (extended outage)."""
    step = FaultStep(at_s=10.0, action="stop", target="home", duration_s=60.0)
    assert step.duration_s == 60.0


def test_bva_target_resolver_home_default() -> None:
    """BVA: target 'home' resolves to default rabbit1."""
    injector = FaultInjector()
    assert injector.resolve_target("home") == "rabbit1"


def test_bva_target_resolver_home_custom() -> None:
    """BVA: target 'home' resolves to specified home node."""
    injector = FaultInjector()
    assert injector.resolve_target("home", home_node="rabbit3") == "rabbit3"


def test_bva_target_resolver_leader_default() -> None:
    """BVA: target 'leader' falls back to the home node (rabbit1) when no leader can be looked up.
    The lookup is stubbed: a live broker's real leader must not decide a unit test."""
    from rmqbench.targets import TargetResolver

    def unavailable(**_kwargs):
        raise RuntimeError("no broker")

    injector = FaultInjector()
    injector.resolver = TargetResolver(queue_info_fn=unavailable)
    assert injector.resolve_target("leader") == "rabbit1"


def test_bva_target_resolver_leader_custom() -> None:
    """BVA: target 'leader' resolves to current queue leader."""
    injector = FaultInjector()
    assert injector.resolve_target("leader", leader_node="rabbit2") == "rabbit2"


def test_bva_target_resolver_node_1() -> None:
    """BVA: target 'node:rabbit1' strips prefix."""
    injector = FaultInjector()
    assert injector.resolve_target("node:rabbit1") == "rabbit1"


def test_bva_target_resolver_node_2() -> None:
    """BVA: target 'node:rabbit2' strips prefix."""
    injector = FaultInjector()
    assert injector.resolve_target("node:rabbit2") == "rabbit2"


def test_bva_target_resolver_node_3() -> None:
    """BVA: target 'node:rabbit3' strips prefix."""
    injector = FaultInjector()
    assert injector.resolve_target("node:rabbit3") == "rabbit3"


def test_bva_target_resolver_consumer_zero() -> None:
    """BVA: target 'consumer:0' preserved."""
    injector = FaultInjector()
    assert injector.resolve_target("consumer:0") == "consumer:0"


def test_bva_target_resolver_consumer_max() -> None:
    """BVA: target 'consumer:99' preserved."""
    injector = FaultInjector()
    assert injector.resolve_target("consumer:99") == "consumer:99"


def test_bva_action_kill() -> None:
    """BVA: Action kill dispatches."""
    step = FaultStep(at_s=0.0, action="kill", target="rabbit1")
    res = FaultInjector().execute_step(step)
    assert res["action"] == "kill"


def test_bva_action_stop() -> None:
    """BVA: Action stop dispatches."""
    step = FaultStep(at_s=0.0, action="stop", target="rabbit1")
    res = FaultInjector().execute_step(step)
    assert res["action"] == "stop"


def test_bva_action_start() -> None:
    """BVA: Action start dispatches."""
    step = FaultStep(at_s=0.0, action="start", target="rabbit1")
    res = FaultInjector().execute_step(step)
    assert res["action"] == "start"


def test_bva_action_pause() -> None:
    """BVA: Action pause dispatches."""
    step = FaultStep(at_s=0.0, action="pause", target="rabbit1")
    res = FaultInjector().execute_step(step)
    assert res["action"] == "pause"


def test_bva_action_unpause() -> None:
    """BVA: Action unpause dispatches."""
    step = FaultStep(at_s=0.0, action="unpause", target="rabbit1")
    res = FaultInjector().execute_step(step)
    assert res["action"] == "unpause"


def test_bva_action_disk_alarm() -> None:
    """BVA: Action disk_alarm dispatches."""
    step = FaultStep(at_s=0.0, action="disk_alarm", target="rabbit1", limit_bytes=50_000_000)
    res = FaultInjector().execute_step(step)
    assert res["action"] == "disk_alarm"


def test_bva_action_network_delay() -> None:
    """BVA: Action network_delay dispatches."""
    step = FaultStep(at_s=0.0, action="network_delay", target="rabbit1", latency_ms=100)
    res = FaultInjector().execute_step(step)
    assert res["action"] == "network_delay"


def test_bva_action_network_loss() -> None:
    """BVA: Action network_loss dispatches."""
    step = FaultStep(at_s=0.0, action="network_loss", target="rabbit1", toxicity=0.2)
    res = FaultInjector().execute_step(step)
    assert res["action"] == "network_loss"


def test_bva_disk_limit_bytes_zero() -> None:
    """BVA: Disk alarm limit_bytes = 0."""
    step = FaultStep(at_s=0.0, action="disk_alarm", target="rabbit1", limit_bytes=0)
    assert step.limit_bytes == 0


def test_bva_disk_limit_bytes_50mb() -> None:
    """BVA: Disk alarm limit_bytes = 50MB (50,000,000 bytes)."""
    step = FaultStep(at_s=0.0, action="disk_alarm", target="rabbit1", limit_bytes=50_000_000)
    assert step.limit_bytes == 50_000_000


def test_bva_disk_limit_bytes_100gb() -> None:
    """BVA: Disk alarm limit_bytes = 100GB (100,000,000,000 bytes)."""
    step = FaultStep(at_s=0.0, action="disk_alarm", target="rabbit1", limit_bytes=100_000_000_000)
    assert step.limit_bytes == 100_000_000_000


def test_bva_network_latency_ms_zero() -> None:
    """BVA: Toxiproxy network delay latency_ms = 0."""
    step = FaultStep(at_s=0.0, action="network_delay", target="rabbit1", latency_ms=0)
    assert step.latency_ms == 0


def test_bva_network_latency_ms_one() -> None:
    """BVA: Toxiproxy latency_ms = 1."""
    step = FaultStep(at_s=0.0, action="network_delay", target="rabbit1", latency_ms=1)
    assert step.latency_ms == 1


def test_bva_network_latency_ms_10s() -> None:
    """BVA: Toxiproxy latency_ms = 10000 (10s extreme lag)."""
    step = FaultStep(at_s=0.0, action="network_delay", target="rabbit1", latency_ms=10000)
    assert step.latency_ms == 10000


def test_bva_network_toxicity_zero() -> None:
    """BVA: Toxiproxy toxicity = 0.0 (no packet corruption)."""
    step = FaultStep(at_s=0.0, action="network_loss", target="rabbit1", toxicity=0.0)
    assert step.toxicity == 0.0


def test_bva_network_toxicity_half() -> None:
    """BVA: Toxiproxy toxicity = 0.5 (50% drop rate)."""
    step = FaultStep(at_s=0.0, action="network_loss", target="rabbit1", toxicity=0.5)
    assert step.toxicity == 0.5


def test_bva_network_toxicity_full() -> None:
    """BVA: Toxiproxy toxicity = 1.0 (100% loss / total partition)."""
    step = FaultStep(at_s=0.0, action="network_loss", target="rabbit1", toxicity=1.0)
    assert step.toxicity == 1.0


def test_bva_rate_limit_1_byte_per_sec() -> None:
    """BVA: Extreme bandwidth throttling to 1 B/s."""
    step = FaultStep(at_s=0.0, action="bandwidth_limit", target="rabbit1", rate_limit_bytes_per_s=1)
    assert step.rate_limit_bytes_per_s == 1


def test_bva_rate_limit_1_gb_per_sec() -> None:
    """BVA: Bandwidth limit 1 GB/s (1,000,000,000 B/s)."""
    step = FaultStep(at_s=0.0, action="bandwidth_limit", target="rabbit1", rate_limit_bytes_per_s=1_000_000_000)
    assert step.rate_limit_bytes_per_s == 1_000_000_000


def test_bva_topology_declare_100_queues() -> None:
    """BVA: BrokerEnvironment cleanly provisions large queue topology (100 queues)."""
    env = BrokerEnvironment()  # pure build_topology: no broker calls during `make test`
    queues, bindings = env.build_topology(queue_type="classic", queue_count=100, home_node="rabbit1")
    assert len(queues) == 100 and len(bindings) == 100
    assert queues[99]["name"] == "bench.q.99"
