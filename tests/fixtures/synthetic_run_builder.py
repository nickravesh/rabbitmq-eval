"""Synthetic RunData builder for rabbitmq-eval unit tests.

Enables all §7.1 tests to run on synthetic data without Docker,
matching the raw Parquet and CSV schemas specified in §6.1.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
import numpy as np
import pandas as pd

# Outcome constants per §6.1
OUTCOME_ACKED = 1
OUTCOME_NACKED = 2
OUTCOME_UNKNOWN = 3
OUTCOME_UNCONFIRMED = 4
OUTCOME_RETURNED = 5
VALID_OUTCOMES = {OUTCOME_ACKED, OUTCOME_NACKED, OUTCOME_UNKNOWN, OUTCOME_UNCONFIRMED, OUTCOME_RETURNED}

REQUIRED_PUB_COLUMNS = {"seq", "producer_id", "t_intended_ns", "t_send_ns", "t_confirm_ns", "outcome"}
REQUIRED_DELIV_COLUMNS = {"consumer_id", "producer_id", "seq", "t_send_ns", "t_recv_ns", "redelivered"}
REQUIRED_EVENTS_COLUMNS = {"t_ns", "src", "event", "data"}
REQUIRED_QUEUE_COLUMNS = {"t_ns", "ok", "via_node", "queue", "leader_or_node", "messages_ready", "messages_unacked", "consumers"}
REQUIRED_NODE_COLUMNS = {"t_ns", "node", "ok", "running", "mem_used_bytes", "mem_limit_bytes", "mem_alarm", "disk_free_alarm", "fd_used", "fd_total"}
REQUIRED_CONTAINER_COLUMNS = {"t_ns", "container", "cpu_pct", "mem_usage_bytes", "mem_limit_bytes"}
REQUIRED_WORKERS_COLUMNS = {"t_ns", "role", "worker_id", "cpu_pct", "inflight", "sent", "acked", "nacked", "unknown", "blocked_ms", "pacer_lag_ms_max", "loop_lag_ms_p99", "skipped_slots", "delivered", "ack_failed", "link_state"}

try:
    from rmqbench.metrics.load import RunData
except ImportError:
    @dataclass
    class RunData:
        run_id: str
        meta: dict[str, Any]
        events: pd.DataFrame
        pub: pd.DataFrame
        deliv: pd.DataFrame
        queue: pd.DataFrame
        node: pd.DataFrame
        container: pd.DataFrame
        workers: pd.DataFrame


def empty_pub_df() -> pd.DataFrame:
    """Empty publisher DataFrame with correct schema and dtypes."""
    return pd.DataFrame({
        "seq": pd.Series(dtype="uint64"),
        "producer_id": pd.Series(dtype="uint16"),
        "t_intended_ns": pd.Series(dtype="int64"),
        "t_send_ns": pd.Series(dtype="int64"),
        "t_confirm_ns": pd.Series(dtype="int64"),
        "outcome": pd.Series(dtype="uint8"),
    })


def empty_deliv_df() -> pd.DataFrame:
    """Empty delivery DataFrame with correct schema and dtypes."""
    return pd.DataFrame({
        "consumer_id": pd.Series(dtype="uint16"),
        "producer_id": pd.Series(dtype="uint16"),
        "seq": pd.Series(dtype="uint64"),
        "t_send_ns": pd.Series(dtype="int64"),
        "t_recv_ns": pd.Series(dtype="int64"),
        "redelivered": pd.Series(dtype="bool"),
    })


def empty_events_df() -> pd.DataFrame:
    """Empty events DataFrame with correct schema."""
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "src": pd.Series(dtype="str"),
        "event": pd.Series(dtype="str"),
        "data": pd.Series(dtype="object"),
    })


def empty_queue_df() -> pd.DataFrame:
    """Empty queue_samples DataFrame with correct schema."""
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "ok": pd.Series(dtype="bool"),
        "via_node": pd.Series(dtype="str"),
        "queue": pd.Series(dtype="str"),
        "leader_or_node": pd.Series(dtype="str"),
        "messages_ready": pd.Series(dtype="float64"),
        "messages_unacked": pd.Series(dtype="float64"),
        "consumers": pd.Series(dtype="float64"),
    })


def empty_node_df() -> pd.DataFrame:
    """Empty node_samples DataFrame with correct schema."""
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "node": pd.Series(dtype="str"),
        "ok": pd.Series(dtype="bool"),
        "running": pd.Series(dtype="bool"),
        "mem_used_bytes": pd.Series(dtype="int64"),
        "mem_limit_bytes": pd.Series(dtype="int64"),
        "mem_alarm": pd.Series(dtype="bool"),
        "disk_free_alarm": pd.Series(dtype="bool"),
        "fd_used": pd.Series(dtype="int64"),
        "fd_total": pd.Series(dtype="int64"),
    })


def empty_container_df() -> pd.DataFrame:
    """Empty container_stats DataFrame with correct schema."""
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "container": pd.Series(dtype="str"),
        "cpu_pct": pd.Series(dtype="float64"),
        "mem_usage_bytes": pd.Series(dtype="int64"),
        "mem_limit_bytes": pd.Series(dtype="int64"),
    })


def empty_workers_df() -> pd.DataFrame:
    """Empty worker_stats DataFrame with correct schema."""
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "role": pd.Series(dtype="str"),
        "worker_id": pd.Series(dtype="int64"),
        "cpu_pct": pd.Series(dtype="float64"),
        "inflight": pd.Series(dtype="float64"),
        "sent": pd.Series(dtype="float64"),
        "acked": pd.Series(dtype="float64"),
        "nacked": pd.Series(dtype="float64"),
        "unknown": pd.Series(dtype="float64"),
        "blocked_ms": pd.Series(dtype="float64"),
        "pacer_lag_ms_max": pd.Series(dtype="float64"),
        "loop_lag_ms_p99": pd.Series(dtype="float64"),
        "skipped_slots": pd.Series(dtype="float64"),
        "delivered": pd.Series(dtype="float64"),
        "ack_failed": pd.Series(dtype="float64"),
        "link_state": pd.Series(dtype="str"),
    })


def build_default_meta(
    run_id: str = "exp__test_config__r01",
    experiment: str = "exp",
    config_id: str = "test_config",
    label: str = "classic-1000",
    rep: int = 1,
    topology: str = "single",
    tool: str = "harness",
    queue_type: str = "classic",
    persistent: bool = True,
    confirms: bool = True,
    ack: str = "manual",
    prefetch: int = 100,
    size_bytes: int = 1024,
    producers: int = 1,
    consumers: int = 1,
    rate_total: float = 1000.0,
    warmup_s: float = 15.0,
    duration_s: float = 60.0,
    drain_status: str = "complete",
    status: str = "ok",
    flags: list[str] | None = None,
    t0_ns: int = 1_000_000_000_000,
    bench_cpus: float = 3.0,
) -> dict[str, Any]:
    """meta.json in the §4.6 layout (``config`` = resolved RunConfig, ``timing`` = instants)."""
    return {
        "schema_version": 1,
        "run_id": run_id,
        "experiment": experiment,
        "config_id": config_id,
        "label": label,
        "rep": rep,
        "topology": topology,
        "tool": tool,
        "status": status,
        "flags": flags or [],
        "drain_status": drain_status,
        "config": {
            "config_id": config_id,
            "label": label,
            "topology": topology,
            "tool": tool,
            "queue": {"type": queue_type, "count": 1, "home_node": "rabbit1", "delivery_limit": 20},
            "workload": {
                "producers": producers,
                "consumers": consumers,
                "rate_total": rate_total,
                "size_bytes": size_bytes,
                "pattern": "steady",
                "confirms": confirms,
                "persistent": persistent,
                "max_inflight": 2000,
                "confirm_timeout_s": 10.0,
                "ack": ack,
                "prefetch": prefetch,
                "processing_ms": 0.0,
            },
            "phases": {
                "warmup_s": warmup_s,
                "duration_s": duration_s,
                "pre_fault_s": None,
                "post_fault_s": None,
                "drain_timeout_s": 60.0,
            },
            "fault": None,
            "sustain": None,
        },
        "timing": {
            "t_start_ns": t0_ns,
            "t_fault_ns": None,
            "marks_ns": {
                "warmup_end": t0_ns + int(warmup_s * 1e9),
                "producers_stop": t0_ns + int((warmup_s + duration_s) * 1e9),
                "drain_done": t0_ns + int((warmup_s + duration_s + 5.0) * 1e9),
            },
        },
        "resources": {"bench_cpus": bench_cpus, "broker_cpus": 1.5, "rate_scale": 1.0},
        "host": {"docker_vm": {"ncpu": 10, "mem_bytes": 8_000_000_000, "kernel": "synthetic"}},
        "software": {"rmqbench_version": "1.0.0", "git_commit": "abcdef123456", "git_dirty": False},
        "workers": {"producers": producers, "consumers": consumers, "counters": {}},
    }


def build_synthetic_run(
    run_id: str = "exp__test_config__r01",
    meta: dict[str, Any] | None = None,
    events: pd.DataFrame | None = None,
    pub: pd.DataFrame | None = None,
    deliv: pd.DataFrame | None = None,
    queue: pd.DataFrame | None = None,
    node: pd.DataFrame | None = None,
    container: pd.DataFrame | None = None,
    workers: pd.DataFrame | None = None,
) -> RunData:
    """Construct a full RunData object with specified or default synthetic tables."""
    e = events if events is not None else empty_events_df()
    p = pub if pub is not None else empty_pub_df()
    d = deliv if deliv is not None else empty_deliv_df()
    q = queue if queue is not None else empty_queue_df()
    n = node if node is not None else empty_node_df()
    c = container if container is not None else empty_container_df()
    w = workers if workers is not None else empty_workers_df()

    # Schema column verification
    checks = [
        (p, REQUIRED_PUB_COLUMNS, "pub"),
        (d, REQUIRED_DELIV_COLUMNS, "deliv"),
        (e, REQUIRED_EVENTS_COLUMNS, "events"),
        (q, REQUIRED_QUEUE_COLUMNS, "queue"),
        (n, REQUIRED_NODE_COLUMNS, "node"),
        (c, REQUIRED_CONTAINER_COLUMNS, "container"),
        (w, REQUIRED_WORKERS_COLUMNS, "workers"),
    ]
    for df, req_cols, name in checks:
        missing = req_cols - set(df.columns)
        if missing:
            raise ValueError(f"DataFrame '{name}' missing required columns: {missing}")

    return RunData(
        run_id=run_id,
        meta=meta if meta is not None else build_default_meta(run_id=run_id),
        events=e,
        pub=p,
        deliv=d,
        queue=q,
        node=n,
        container=c,
        workers=w,
    )


class SyntheticRunBuilder:
    """Fluent builder for constructing synthetic RunData test cases."""

    def __init__(self, run_id: str = "exp__test_config__r01") -> None:
        self.run_id = run_id
        self.meta: dict[str, Any] = build_default_meta(run_id=run_id)
        self.events_list: list[dict[str, Any]] = []
        self.pub_rows: list[dict[str, Any]] = []
        self.deliv_rows: list[dict[str, Any]] = []
        self.queue_rows: list[dict[str, Any]] = []
        self.node_rows: list[dict[str, Any]] = []
        self.container_rows: list[dict[str, Any]] = []
        self.worker_rows: list[dict[str, Any]] = []

    @property
    def t0(self) -> int:
        return int(self.meta["timing"]["t_start_ns"])

    def set_workload(
        self,
        rate_total: float = 1000.0,
        warmup_s: float = 15.0,
        duration_s: float = 60.0,
        drain_timeout_s: float = 60.0,
        producers: int = 1,
        consumers: int = 1,
        confirms: bool = True,
        persistent: bool = True,
        queue_type: str = "classic",
        drain_status: str = "complete",
        max_inflight: int = 2000,
        queue_count: int = 1,
    ) -> SyntheticRunBuilder:
        cfg = self.meta["config"]
        wl = cfg["workload"]
        wl.update(rate_total=rate_total, producers=producers, consumers=consumers, confirms=confirms,
                  persistent=persistent, max_inflight=max_inflight)
        cfg["queue"]["type"] = queue_type
        cfg["queue"]["count"] = queue_count
        cfg["phases"].update(warmup_s=warmup_s, duration_s=duration_s, drain_timeout_s=drain_timeout_s)
        self.meta["drain_status"] = drain_status
        self.meta["workers"].update(producers=producers, consumers=consumers)
        t0 = self.t0
        marks = self.meta["timing"]["marks_ns"]
        marks["warmup_end"] = t0 + int(warmup_s * 1e9)
        marks["producers_stop"] = t0 + int((warmup_s + duration_s) * 1e9)
        marks["drain_done"] = t0 + int((warmup_s + duration_s + 5.0) * 1e9)
        return self

    def set_fault(
        self,
        t_fault_s: float,
        t_stop_s: float,
        t_drain_s: float | None = None,
        name: str = "kill-home-node",
        warmup_s: float = 15.0,
    ) -> SyntheticRunBuilder:
        """Make this a fault run: fault at t0 + t_fault_s, producers stop at t0 + t_stop_s (relative seconds)."""
        t0 = self.t0
        cfg = self.meta["config"]
        cfg["fault"] = {"name": name, "trigger": "auto", "steps": [{"at_s": 0, "action": "kill", "target": "home"}]}
        cfg["phases"].update(warmup_s=warmup_s, duration_s=None, pre_fault_s=t_fault_s - warmup_s,
                             post_fault_s=t_stop_s - t_fault_s)
        self.meta["timing"]["t_fault_ns"] = t0 + int(round(t_fault_s * 1e9))
        marks = self.meta["timing"]["marks_ns"]
        marks["warmup_end"] = t0 + int(round(warmup_s * 1e9))
        marks["producers_stop"] = t0 + int(round(t_stop_s * 1e9))
        marks["drain_done"] = t0 + int(round((t_drain_s if t_drain_s is not None else t_stop_s + 5) * 1e9))
        return self

    def set_unexpected(self, consumer_id: int, count: int) -> SyntheticRunBuilder:
        self.meta["workers"]["counters"][f"consumer-{consumer_id}"] = {"delivered": 0, "unexpected": count, "ack_failed": 0}
        return self

    def add_pub_row(
        self,
        seq: int,
        producer_id: int = 0,
        t_intended_ns: int = 0,
        t_send_ns: int = 0,
        t_confirm_ns: int = 0,
        outcome: int = OUTCOME_ACKED,
    ) -> SyntheticRunBuilder:
        if outcome not in VALID_OUTCOMES:
            raise ValueError(f"Invalid outcome code {outcome}. Must be in {VALID_OUTCOMES}")
        self.pub_rows.append({
            "seq": np.uint64(seq),
            "producer_id": np.uint16(producer_id),
            "t_intended_ns": np.int64(t_intended_ns),
            "t_send_ns": np.int64(t_send_ns),
            "t_confirm_ns": np.int64(t_confirm_ns),
            "outcome": np.uint8(outcome),
        })
        return self

    def add_deliv_row(
        self,
        seq: int,
        producer_id: int = 0,
        consumer_id: int = 0,
        t_send_ns: int = 0,
        t_recv_ns: int = 0,
        redelivered: bool = False,
    ) -> SyntheticRunBuilder:
        self.deliv_rows.append({
            "consumer_id": np.uint16(consumer_id),
            "producer_id": np.uint16(producer_id),
            "seq": np.uint64(seq),
            "t_send_ns": np.int64(t_send_ns),
            "t_recv_ns": np.int64(t_recv_ns),
            "redelivered": bool(redelivered),
        })
        return self

    def add_event(self, t_ns: int, event: str, src: str = "orchestrator", data: dict[str, Any] | None = None) -> SyntheticRunBuilder:
        self.events_list.append({
            "t_ns": np.int64(t_ns),
            "src": str(src),
            "event": str(event),
            "data": data or {},
        })
        return self

    def add_queue_sample(
        self,
        t_ns: int,
        messages_ready: float = 0.0,
        messages_unacked: float = 0.0,
        consumers: float = 1.0,
        ok: bool = True,
        queue: str = "bench.q.0",
        via_node: str = "rabbit1",
        leader_or_node: str = "rabbit1",
    ) -> SyntheticRunBuilder:
        self.queue_rows.append({
            "t_ns": np.int64(t_ns),
            "ok": bool(ok),
            "via_node": via_node,
            "queue": queue,
            "leader_or_node": leader_or_node,
            "messages_ready": float(messages_ready),
            "messages_unacked": float(messages_unacked),
            "consumers": float(consumers),
        })
        return self

    def add_node_sample(
        self,
        t_ns: int,
        node: str = "rabbit1",
        ok: bool = True,
        running: bool = True,
        mem_used_bytes: int = 100_000_000,
        mem_limit_bytes: int = 1_000_000_000,
        mem_alarm: bool = False,
        disk_free_alarm: bool = False,
        fd_used: int = 50,
        fd_total: int = 1024,
    ) -> SyntheticRunBuilder:
        self.node_rows.append({
            "t_ns": np.int64(t_ns),
            "node": node,
            "ok": bool(ok),
            "running": bool(running),
            "mem_used_bytes": np.int64(mem_used_bytes),
            "mem_limit_bytes": np.int64(mem_limit_bytes),
            "mem_alarm": bool(mem_alarm),
            "disk_free_alarm": bool(disk_free_alarm),
            "fd_used": np.int64(fd_used),
            "fd_total": np.int64(fd_total),
        })
        return self

    def add_worker_stat(
        self,
        t_ns: int,
        role: str = "producer",
        worker_id: int = 0,
        cpu_pct: float = 10.0,
        inflight: float = 0.0,
        pacer_lag_ms_max: float = 0.0,
        loop_lag_ms_p99: float = 1.0,
        sent: float = 1000.0,
        acked: float = 1000.0,
        nacked: float = 0.0,
        unknown: float = 0.0,
        blocked_ms: float = 0.0,
        skipped_slots: float = 0.0,
        delivered: float = 0.0,
        ack_failed: float = 0.0,
        link_state: str = "UP",
    ) -> SyntheticRunBuilder:
        self.worker_rows.append({
            "t_ns": np.int64(t_ns),
            "role": role,
            "worker_id": worker_id,
            "cpu_pct": float(cpu_pct),
            "inflight": float(inflight),
            "sent": float(sent),
            "acked": float(acked),
            "nacked": float(nacked),
            "unknown": float(unknown),
            "blocked_ms": float(blocked_ms),
            "pacer_lag_ms_max": float(pacer_lag_ms_max),
            "loop_lag_ms_p99": float(loop_lag_ms_p99),
            "skipped_slots": float(skipped_slots),
            "delivered": float(delivered),
            "ack_failed": float(ack_failed),
            "link_state": link_state,
        })
        return self

    def add_container_stat(
        self,
        t_ns: int,
        container: str = "bench",
        cpu_pct: float = 10.0,
        mem_usage_bytes: int = 100_000_000,
        mem_limit_bytes: int = 3_000_000_000,
    ) -> SyntheticRunBuilder:
        self.container_rows.append({
            "t_ns": np.int64(t_ns),
            "container": container,
            "cpu_pct": float(cpu_pct),
            "mem_usage_bytes": np.int64(mem_usage_bytes),
            "mem_limit_bytes": np.int64(mem_limit_bytes),
        })
        return self

    def build(self) -> RunData:
        pub = pd.DataFrame(self.pub_rows) if self.pub_rows else empty_pub_df()
        deliv = pd.DataFrame(self.deliv_rows) if self.deliv_rows else empty_deliv_df()
        events = pd.DataFrame(self.events_list) if self.events_list else empty_events_df()
        queue = pd.DataFrame(self.queue_rows) if self.queue_rows else empty_queue_df()
        node = pd.DataFrame(self.node_rows) if self.node_rows else empty_node_df()
        container = pd.DataFrame(self.container_rows) if self.container_rows else empty_container_df()
        workers = pd.DataFrame(self.worker_rows) if self.worker_rows else empty_workers_df()

        # Enforce dtypes on pub if non-empty
        if not pub.empty:
            pub = pub.astype({
                "seq": "uint64",
                "producer_id": "uint16",
                "t_intended_ns": "int64",
                "t_send_ns": "int64",
                "t_confirm_ns": "int64",
                "outcome": "uint8",
            })
        if not deliv.empty:
            deliv = deliv.astype({
                "consumer_id": "uint16",
                "producer_id": "uint16",
                "seq": "uint64",
                "t_send_ns": "int64",
                "t_recv_ns": "int64",
                "redelivered": "bool",
            })

        return build_synthetic_run(
            run_id=self.run_id,
            meta=self.meta,
            events=events,
            pub=pub,
            deliv=deliv,
            queue=queue,
            node=node,
            container=container,
            workers=workers,
        )
