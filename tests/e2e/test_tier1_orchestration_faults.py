"""Tier 1 E2E tests for Features 12–15: Sampler, Reset, and Fault Injector."""

from __future__ import annotations

from pathlib import Path
import pandas as pd
import pytest

from rmqbench.collect.events import CLOSED_EVENT_SET, EventLog, read_events
from rmqbench.collect.sampler import (
    CONTAINER_STATS_HEADER,
    NODE_SAMPLES_HEADER,
    QUEUE_SAMPLES_HEADER,
    Sampler,
)
from rmqbench.environment import BrokerEnvironment
from rmqbench.faults.injector import FaultInjector, FaultStep

pytestmark = pytest.mark.e2e


def test_event_log_emit_and_file_creation(tmp_path: Path) -> None:
    """Feature 13: EventLog emits JSONL events with monotonic timestamps."""
    fpath = tmp_path / "events.jsonl"
    logger = EventLog(fpath, src="orchestrator")
    t1 = logger.emit("run_start", experiment="test_exp")
    t2 = logger.emit("t_start", rate=1000)

    assert fpath.exists()
    assert t2 >= t1
    events = read_events(fpath)
    assert len(events) == 2
    assert events[0]["event"] == "run_start"
    assert events[1]["event"] == "t_start"


def test_event_log_invalid_event_raises(tmp_path: Path) -> None:
    """Feature 13: EventLog enforces closed event set per §2.6."""
    logger = EventLog(tmp_path / "events.jsonl")
    with pytest.raises(ValueError, match="closed event set"):
        logger.emit("nonexistent_event_name")


def test_event_log_monotonic_timestamps(tmp_path: Path) -> None:
    """Feature 13: Events emitted sequentially maintain non-decreasing nanosecond timestamps."""
    logger = EventLog(tmp_path / "events.jsonl")
    t_prev = 0
    for name in ("run_start", "env_reset_start", "env_reset_done", "topology_declared", "worker_ready"):
        t_curr = logger.emit(name)
        assert t_curr >= t_prev
        t_prev = t_curr


def test_read_events_multi_file_aggregation(tmp_path: Path) -> None:
    """Feature 13: read_events aggregates and sorts records across multiple files."""
    f1 = tmp_path / "events-orch.jsonl"
    f2 = tmp_path / "events-prod.jsonl"
    EventLog(f1, src="orchestrator").emit("run_start")
    EventLog(f2, src="producer").emit("worker_ready")

    combined = read_events([f1, f2])
    assert len(combined) == 2
    assert combined[0]["t_ns"] <= combined[1]["t_ns"]


def test_sampler_initializes_csv_files(tmp_path: Path) -> None:
    """Feature 12: Sampler creates all 3 telemetry CSV files on initialization."""
    out_dir = tmp_path / "telemetry"
    Sampler(out_dir)
    assert (out_dir / "queue_samples.csv").exists()
    assert (out_dir / "node_samples.csv").exists()
    assert (out_dir / "container_stats.csv").exists()


def test_sampler_queue_csv_headers(tmp_path: Path) -> None:
    """Feature 12: queue_samples.csv header matches §6.1 specification."""
    out_dir = tmp_path / "telemetry_q"
    Sampler(out_dir)
    df = pd.read_csv(out_dir / "queue_samples.csv")
    for col in QUEUE_SAMPLES_HEADER:
        assert col in df.columns, f"Missing header column {col}"


def test_sampler_node_csv_headers(tmp_path: Path) -> None:
    """Feature 12: node_samples.csv header matches §6.1 specification."""
    out_dir = tmp_path / "telemetry_n"
    Sampler(out_dir)
    df = pd.read_csv(out_dir / "node_samples.csv")
    for col in NODE_SAMPLES_HEADER:
        assert col in df.columns, f"Missing header column {col}"


def test_sampler_container_csv_headers(tmp_path: Path) -> None:
    """Feature 12: container_stats.csv header matches §6.1 specification."""
    out_dir = tmp_path / "telemetry_c"
    Sampler(out_dir)
    df = pd.read_csv(out_dir / "container_stats.csv")
    for col in CONTAINER_STATS_HEADER:
        assert col in df.columns, f"Missing header column {col}"


def test_sampler_tolerates_dead_node(tmp_path: Path) -> None:
    """Feature 12: Sampler records ok=False when target node is dead without unhandled exception."""
    out_dir = tmp_path / "telemetry_dead"
    sampler = Sampler(out_dir)
    sampler.record_node_sample(node="rabbit2", ok=False, running=False)

    df = pd.read_csv(out_dir / "node_samples.csv")
    assert len(df) == 1
    assert df["ok"].iloc[0] == False
    assert df["running"].iloc[0] == False


def test_sampler_sample_once_execution(tmp_path: Path) -> None:
    """Feature 12: sample_once produces a synchronized snapshot across queues and nodes."""
    out_dir = tmp_path / "snapshot"
    sampler = Sampler(out_dir, nodes=["rabbit1", "rabbit2"], queues=["bench.q.0"])
    res = sampler.sample_once()
    assert res["status"] == "ok"

    q_df = pd.read_csv(out_dir / "queue_samples.csv")
    n_df = pd.read_csv(out_dir / "node_samples.csv")
    assert len(q_df) == 1
    assert len(n_df) == 2


def test_fault_injector_target_resolver_home() -> None:
    """Feature 15: Target resolver maps 'home' to designated home broker node."""
    injector = FaultInjector()
    resolved = injector.resolve_target("home", home_node="rabbit1")
    assert resolved == "rabbit1"


def test_fault_injector_target_resolver_leader() -> None:
    """Feature 15: Target resolver maps 'leader' to active queue leader."""
    injector = FaultInjector()
    resolved = injector.resolve_target("leader", leader_node="rabbit3")
    assert resolved == "rabbit3"


def test_fault_injector_target_resolver_node_prefix() -> None:
    """Feature 15: Target resolver strips 'node:' prefix."""
    injector = FaultInjector()
    resolved = injector.resolve_target("node:rabbit2")
    assert resolved == "rabbit2"


def test_fault_injector_target_resolver_consumer_prefix() -> None:
    """Feature 15: Target resolver preserves consumer worker target names."""
    injector = FaultInjector()
    resolved = injector.resolve_target("consumer:1")
    assert resolved == "consumer:1"


def test_fault_injector_dispatch_kill_action() -> None:
    """Feature 14: FaultInjector dispatches kill action."""
    injector = FaultInjector()
    step = FaultStep(at_s=10.0, action="kill", target="rabbit1")
    res = injector.execute_step(step, home_node="rabbit1")
    assert res["action"] == "kill"
    assert res["target"] == "rabbit1"
    assert res["status"] == "dispatched"


def test_fault_injector_dispatch_pause_action() -> None:
    """Feature 14: FaultInjector dispatches pause action."""
    injector = FaultInjector()
    step = FaultStep(at_s=15.0, action="pause", target="home", duration_s=5.0)
    res = injector.execute_step(step, home_node="rabbit2")
    assert res["action"] == "pause"
    assert res["target"] == "rabbit2"
    assert res["duration_s"] == 5.0


@pytest.mark.integration  # wipes and restarts the live broker containers
def test_broker_environment_reset_timings() -> None:
    """Feature 13: BrokerEnvironment reset returns timing record for lifecycle steps."""
    env = BrokerEnvironment(topology="single")
    timings = env.reset()
    assert "stop" in timings
    assert "wipe" in timings
    assert "start" in timings
    assert "cluster" in timings
    assert timings["stop"] >= 0.0
    assert timings["wipe"] >= 0.0
    assert timings["start"] >= 0.0


@pytest.mark.integration  # wipes and restarts the live broker containers
def test_broker_environment_cluster_reset_keys() -> None:
    """Feature 13: Cluster topology reset tracks cluster verification phase."""
    env = BrokerEnvironment(topology="cluster3")
    timings = env.reset()
    assert timings["cluster"] > 0.0
