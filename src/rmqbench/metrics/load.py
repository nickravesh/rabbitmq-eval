"""RunData loader (§2.6 metrics/load.py) and the run time base of §5.0."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

NS = 1_000_000_000

OUTCOME_ACKED = 1
OUTCOME_NACKED = 2
OUTCOME_UNKNOWN = 3
OUTCOME_UNCONFIRMED = 4
OUTCOME_RETURNED = 5


@dataclass
class RunData:
    """All raw files of one run directory."""

    run_id: str
    meta: dict[str, Any]
    events: pd.DataFrame
    pub: pd.DataFrame
    deliv: pd.DataFrame
    queue: pd.DataFrame
    node: pd.DataFrame
    container: pd.DataFrame
    workers: pd.DataFrame


@dataclass(frozen=True)
class RunTimes:
    """Absolute monotonic-ns instants of one run (§5.0, §5.5).

    ``w_start``/``w_end`` delimit the measured window W of a steady run
    (``[warmup_s, warmup_s + duration_s)`` relative seconds). Fault runs have no
    W; for them ``w_start`` is the warm-up end and ``w_end`` is ``t_stop`` (used
    only for latency and client-flag windows, see DEV-005).
    """

    t0: int
    warmup_s: float
    duration_s: float | None
    w_start: int
    w_end: int
    t_f: int | None
    t_stop: int
    t_drain: int | None
    post_fault_s: float | None

    def rel(self, t_ns: int | float) -> float:
        return (t_ns - self.t0) / NS


def config_of(run: RunData) -> dict[str, Any]:
    """Resolved RunConfig dict stored in meta.json (§4.6 ``config``)."""
    return run.meta.get("config") or {}


def section(run: RunData, name: str) -> dict[str, Any]:
    return config_of(run).get(name) or {}


def run_times(run: RunData) -> RunTimes:
    """Time base of a run from meta.json ``timing`` and the resolved config."""
    timing = run.meta.get("timing") or {}
    marks = timing.get("marks_ns") or {}
    phases = section(run, "phases")
    t0 = timing.get("t_start_ns")
    if t0 is None:
        raise ValueError(f"run {run.run_id}: meta.timing.t_start_ns missing")
    t0 = int(t0)
    warmup_s = float(phases.get("warmup_s") or 0.0)
    duration_s = phases.get("duration_s")
    t_f = timing.get("t_fault_ns")
    if t_f is None and not run.events.empty and "event" in run.events:
        ev = run.events[run.events["event"] == "t_fault"]
        if not ev.empty:
            t_f = int(ev["t_ns"].iloc[0])
    w_start = t0 + int(round(warmup_s * NS))
    t_stop = marks.get("producers_stop")
    if t_f is None and duration_s is not None:
        w_end = w_start + int(round(float(duration_s) * NS))
        if t_stop is None:
            t_stop = w_end
    else:
        if t_stop is None:
            post = phases.get("post_fault_s")
            t_stop = int(t_f) + int(round(float(post) * NS)) if (t_f is not None and post is not None) else None
        if t_stop is None:
            raise ValueError(f"run {run.run_id}: producers_stop instant unknown")
        w_end = int(t_stop)
    t_drain = marks.get("drain_done")
    return RunTimes(
        t0=t0,
        warmup_s=warmup_s,
        duration_s=float(duration_s) if duration_s is not None and t_f is None else None,
        w_start=w_start,
        w_end=int(w_end),
        t_f=int(t_f) if t_f is not None else None,
        t_stop=int(t_stop),
        t_drain=int(t_drain) if t_drain is not None else None,
        post_fault_s=phases.get("post_fault_s"),
    )


def first_deliveries(deliv: pd.DataFrame) -> pd.DataFrame:
    """For each key (producer_id, seq) the delivery row with the smallest t_recv (§5.0)."""
    if deliv.empty:
        return deliv
    d = deliv.sort_values("t_recv_ns", kind="stable")
    return d.drop_duplicates(subset=["producer_id", "seq"], keep="first")


def queue_depth(run: RunData) -> pd.DataFrame:
    """Depth series (ready + unacked summed over queues) from ``ok`` samples: columns t_ns, depth."""
    q = run.queue
    if q.empty:
        return pd.DataFrame({"t_ns": pd.Series(dtype="int64"), "depth": pd.Series(dtype="float64")})
    ok = q[_truthy(q["ok"])]
    if ok.empty:
        return pd.DataFrame({"t_ns": pd.Series(dtype="int64"), "depth": pd.Series(dtype="float64")})
    d = ok.assign(depth=ok["messages_ready"].astype(float) + ok["messages_unacked"].astype(float))
    out = d.groupby("t_ns", as_index=False)["depth"].sum()
    return out.sort_values("t_ns").reset_index(drop=True)


def _truthy(s: pd.Series) -> pd.Series:
    if s.dtype == bool:
        return s
    return s.astype(str).str.lower().isin(["true", "1", "1.0"])


def truthy(s: pd.Series) -> pd.Series:
    """Boolean view of a CSV column that may hold True/False strings or blanks."""
    return _truthy(s)


def median_or_none(values: Any) -> float | None:
    arr = np.asarray(values, dtype=float)
    arr = arr[~np.isnan(arr)]
    return float(np.median(arr)) if arr.size else None


def is_nan(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


# ---------------------------------------------------------------------------- files


def _read_csv(path: Path) -> pd.DataFrame | None:
    if not path.exists():
        return None
    return pd.read_csv(path)


def load_run(run_dir: Path | str) -> RunData:
    """Load every raw file of a run directory (§6.1)."""
    p = Path(run_dir)
    meta: dict[str, Any] = {}
    if (p / "meta.json").exists():
        meta = json.loads((p / "meta.json").read_text(encoding="utf-8"))
    run_id = meta.get("run_id", p.name)

    records: list[dict[str, Any]] = []
    for ef in sorted(p.glob("events-*.jsonl")):
        for line in ef.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))
    records.sort(key=lambda r: r.get("t_ns", 0))
    events = pd.DataFrame(records, columns=["t_ns", "src", "event", "data"]) if records else _empty(
        {"t_ns": "int64", "src": "object", "event": "object", "data": "object"}
    )

    pub_files = sorted(p.glob("producer-*.parquet"))
    pub = pd.concat([pd.read_parquet(f) for f in pub_files], ignore_index=True) if pub_files else _empty(
        {"producer_id": "uint16", "seq": "uint64", "t_intended_ns": "int64", "t_send_ns": "int64",
         "t_confirm_ns": "int64", "outcome": "uint8"}
    )
    deliv_files = sorted(p.glob("consumer-*.parquet"))
    deliv = pd.concat([pd.read_parquet(f) for f in deliv_files], ignore_index=True) if deliv_files else _empty(
        {"consumer_id": "uint16", "producer_id": "uint16", "seq": "uint64", "t_send_ns": "int64",
         "t_recv_ns": "int64", "redelivered": "bool"}
    )

    queue = _read_csv(p / "queue_samples.csv")
    if queue is None:
        queue = _empty({"t_ns": "int64", "ok": "bool", "via_node": "object", "queue": "object",
                        "leader_or_node": "object", "messages_ready": "float64",
                        "messages_unacked": "float64", "consumers": "float64"})
    node = _read_csv(p / "node_samples.csv")
    if node is None:
        node = _empty({"t_ns": "int64", "node": "object", "ok": "bool", "running": "object",
                       "mem_used_bytes": "float64", "mem_limit_bytes": "float64", "mem_alarm": "object",
                       "disk_free_alarm": "object", "fd_used": "float64", "fd_total": "float64"})
    container = _read_csv(p / "container_stats.csv")
    if container is None:
        container = _empty({"t_ns": "int64", "container": "object", "cpu_pct": "float64",
                            "mem_usage_bytes": "float64", "mem_limit_bytes": "float64"})
    w_files = sorted(p.glob("worker_stats-*.csv"))
    workers = pd.concat([pd.read_csv(f) for f in w_files], ignore_index=True) if w_files else _empty(
        {"t_ns": "int64", "role": "object", "worker_id": "int64", "cpu_pct": "float64", "inflight": "float64",
         "sent": "float64", "acked": "float64", "nacked": "float64", "unknown": "float64",
         "blocked_ms": "float64", "pacer_lag_ms_max": "float64", "loop_lag_ms_p99": "float64",
         "skipped_slots": "float64", "delivered": "float64", "ack_failed": "float64", "link_state": "object",
         "redelivered": "float64", "lat_p50_ms": "float64", "lat_p99_ms": "float64"}
    )
    return RunData(run_id=run_id, meta=meta, events=events, pub=pub, deliv=deliv,
                   queue=queue, node=node, container=container, workers=workers)


def _empty(schema: dict[str, str]) -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in schema.items()})
