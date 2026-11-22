"""Loader for Parquet and CSV run logs into RunData container."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any
import pandas as pd


@dataclass
class RunData:
    """In-memory representation of all logs for a single benchmark run."""

    run_id: str
    meta: dict[str, Any]
    events: pd.DataFrame
    pub: pd.DataFrame
    deliv: pd.DataFrame
    queue: pd.DataFrame
    node: pd.DataFrame
    container: pd.DataFrame
    workers: pd.DataFrame


def _empty_pub_df() -> pd.DataFrame:
    return pd.DataFrame({
        "seq": pd.Series(dtype="uint64"),
        "producer_id": pd.Series(dtype="uint16"),
        "t_intended_ns": pd.Series(dtype="int64"),
        "t_send_ns": pd.Series(dtype="int64"),
        "t_confirm_ns": pd.Series(dtype="int64"),
        "outcome": pd.Series(dtype="uint8"),
    })


def _empty_deliv_df() -> pd.DataFrame:
    return pd.DataFrame({
        "consumer_id": pd.Series(dtype="uint16"),
        "producer_id": pd.Series(dtype="uint16"),
        "seq": pd.Series(dtype="uint64"),
        "t_send_ns": pd.Series(dtype="int64"),
        "t_recv_ns": pd.Series(dtype="int64"),
        "redelivered": pd.Series(dtype="bool"),
    })


def _empty_events_df() -> pd.DataFrame:
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "src": pd.Series(dtype="str"),
        "event": pd.Series(dtype="str"),
        "data": pd.Series(dtype="object"),
    })


def _empty_queue_df() -> pd.DataFrame:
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


def _empty_node_df() -> pd.DataFrame:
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


def _empty_container_df() -> pd.DataFrame:
    return pd.DataFrame({
        "t_ns": pd.Series(dtype="int64"),
        "container": pd.Series(dtype="str"),
        "cpu_pct": pd.Series(dtype="float64"),
        "mem_usage_bytes": pd.Series(dtype="int64"),
        "mem_limit_bytes": pd.Series(dtype="int64"),
    })


def _empty_workers_df() -> pd.DataFrame:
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


def load_run(run_dir: Path | str) -> RunData:
    """Load run artifacts from directory into RunData dataclass."""
    p = Path(run_dir)

    # 1. meta.json
    meta_file = p / "meta.json"
    meta: dict[str, Any] = {}
    if meta_file.exists():
        with meta_file.open("r", encoding="utf-8") as f:
            meta = json.load(f)
    run_id = meta.get("run_id", p.name)

    # 2. events-*.jsonl or events*.jsonl
    event_files = sorted(p.glob("events*.jsonl"))
    event_records: list[dict[str, Any]] = []
    for ef in event_files:
        with ef.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        event_records.append(json.loads(line))
                    except Exception:
                        pass
    if event_records:
        event_records.sort(key=lambda r: r.get("t_ns", 0))
        events_df = pd.DataFrame(event_records)
    else:
        events_df = _empty_events_df()

    # 3. producer-*.parquet or publishes/*.parquet
    pub_files = sorted(p.glob("producer*.parquet")) or sorted(p.glob("publishes/*.parquet"))
    if pub_files:
        pub_dfs = [pd.read_parquet(pf) for pf in pub_files]
        pub_df = pd.concat(pub_dfs, ignore_index=True)
    else:
        pub_df = _empty_pub_df()

    # 4. consumer-*.parquet or deliveries/*.parquet
    deliv_files = sorted(p.glob("consumer*.parquet")) or sorted(p.glob("deliveries/*.parquet"))
    if deliv_files:
        deliv_dfs = [pd.read_parquet(df) for df in deliv_files]
        deliv_df = pd.concat(deliv_dfs, ignore_index=True)
    else:
        deliv_df = _empty_deliv_df()

    # 5. queue_samples.csv
    q_file = p / "queue_samples.csv"
    if q_file.exists():
        queue_df = pd.read_csv(q_file)
    else:
        queue_df = _empty_queue_df()

    # 6. node_samples.csv
    n_file = p / "node_samples.csv"
    if n_file.exists():
        node_df = pd.read_csv(n_file)
    else:
        node_df = _empty_node_df()

    # 7. container_stats.csv
    c_file = p / "container_stats.csv"
    if c_file.exists():
        container_df = pd.read_csv(c_file)
    else:
        container_df = _empty_container_df()

    # 8. worker_stats-*.csv
    w_files = sorted(p.glob("worker_stats-*.csv"))
    if w_files:
        w_dfs = [pd.read_csv(wf) for wf in w_files]
        workers_df = pd.concat(w_dfs, ignore_index=True)
    else:
        workers_df = _empty_workers_df()

    return RunData(
        run_id=run_id,
        meta=meta,
        events=events_df,
        pub=pub_df,
        deliv=deliv_df,
        queue=queue_df,
        node=node_df,
        container=container_df,
        workers=workers_df,
    )
