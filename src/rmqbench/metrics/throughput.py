"""Throughput metrics calculation and 5-condition sustainable throughput rules (T1-T9)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
import numpy as np
import pandas as pd
from rmqbench.metrics.latency import latency_stats
from rmqbench.spec import SustainSpec

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData


def is_config_sustainable(rep_sustainable: list[bool]) -> bool:
    """A configuration is sustainable iff fraction of valid reps is strictly > 0.5."""
    if not rep_sustainable:
        return False
    return (sum(1 for s in rep_sustainable if s) / len(rep_sustainable)) > 0.5


def bin_rates(run: RunData) -> pd.DataFrame:
    """Compute 1 Hz rate bins for offered, published, consumed, and consumed_all."""
    t_marks = run.meta.get("t_marks", {})
    t_start_ns = t_marks.get("t_start_ns", t_marks.get("t0_ns", 0))

    # Determine maximum time
    max_t = t_start_ns
    if not run.deliv.empty:
        max_t = max(max_t, run.deliv["t_recv_ns"].max())
    if not run.pub.empty:
        max_t = max(max_t, run.pub["t_send_ns"].max())

    total_seconds = max(1, int(np.ceil((max_t - t_start_ns) / 1e9)) + 1)
    seconds_idx = pd.Index(range(total_seconds), name="second")

    df = pd.DataFrame(
        0.0,
        index=seconds_idx,
        columns=["offered", "published", "consumed", "consumed_all"],
    )

    if not run.pub.empty:
        pub_sec = (run.pub["t_send_ns"] - t_start_ns) // int(1e9)
        pub_counts = pub_sec.value_counts()
        for s, c in pub_counts.items():
            if s in df.index:
                df.at[s, "published"] = float(c)

        if "t_intended_ns" in run.pub.columns:
            off_sec = (run.pub["t_intended_ns"] - t_start_ns) // int(1e9)
            off_counts = off_sec.value_counts()
            for s, c in off_counts.items():
                if s in df.index:
                    df.at[s, "offered"] = float(c)

    if not run.deliv.empty:
        deliv_sec = (run.deliv["t_recv_ns"] - t_start_ns) // int(1e9)
        all_counts = deliv_sec.value_counts()
        for s, c in all_counts.items():
            if s in df.index:
                df.at[s, "consumed_all"] = float(c)

        first_deliv = run.deliv[run.deliv["redelivered"] == False]
        first_sec = (first_deliv["t_recv_ns"] - t_start_ns) // int(1e9)
        first_counts = first_sec.value_counts()
        for s, c in first_counts.items():
            if s in df.index:
                df.at[s, "consumed"] = float(c)

    return df


def steady_throughput(run: RunData) -> dict[str, float]:
    """Calculate mean offered, published, and consumed rates over the measurement window."""
    t_marks = run.meta.get("t_marks", {})
    warmup_end_ns = t_marks.get("warmup_end_ns", 0)
    producers_stop_ns = t_marks.get("producers_stop_ns", int(1e18))
    duration_s = max(1.0, (producers_stop_ns - warmup_end_ns) / 1e9)

    # First deliveries in measured window
    consumed_count = 0
    if not run.deliv.empty:
        first_deliv = run.deliv[run.deliv["redelivered"] == False]
        w_deliv = first_deliv[
            (first_deliv["t_send_ns"] >= warmup_end_ns)
            & (first_deliv["t_send_ns"] < producers_stop_ns)
        ]
        consumed_count = len(w_deliv)

    # Published in measured window
    pub_count = 0
    offered_count = 0
    if not run.pub.empty:
        w_pub = run.pub[
            (run.pub["t_send_ns"] >= warmup_end_ns)
            & (run.pub["t_send_ns"] < producers_stop_ns)
        ]
        pub_count = len(w_pub)
        if "t_intended_ns" in run.pub.columns:
            w_off = run.pub[
                (run.pub["t_intended_ns"] >= warmup_end_ns)
                & (run.pub["t_intended_ns"] < producers_stop_ns)
            ]
            offered_count = len(w_off)
        else:
            offered_count = pub_count

    target_rate = float(
        run.meta.get("spec", {}).get("workload", {}).get("rate_total", 0.0)
    )
    offered_mean = offered_count / duration_s if offered_count > 0 else target_rate

    return {
        "consumed_mean": consumed_count / duration_s,
        "published_mean": pub_count / duration_s,
        "offered_mean": offered_mean,
    }


def is_sustainable(run: RunData, sustain: SustainSpec) -> tuple[bool, dict[str, Any]]:
    """Evaluate 5-condition sustainable throughput rules per §5.1."""
    tp = steady_throughput(run)
    consumed_mean = tp["consumed_mean"]
    offered_mean = tp["offered_mean"]

    t_marks = run.meta.get("t_marks", {})
    warmup_end_ns = t_marks.get("warmup_end_ns", 0)
    producers_stop_ns = t_marks.get("producers_stop_ns", int(1e18))
    duration_s = max(1.0, (producers_stop_ns - warmup_end_ns) / 1e9)

    # Condition 1: consumed / offered >= consumed_ratio_min (0.95)
    consumed_ratio = (consumed_mean / offered_mean) if offered_mean > 0 else 0.0
    cond1_ratio = consumed_ratio >= sustain.consumed_ratio_min

    # Condition 2: queue depth growth <= depth_growth_max * offered * duration (0.02 * offered * duration)
    depth_growth = 0.0
    cond2_depth = True
    if not run.queue.empty:
        q_window = run.queue[
            (run.queue["t_ns"] >= warmup_end_ns) & (run.queue["t_ns"] < producers_stop_ns)
        ]
        if not q_window.empty:
            q_start = q_window[q_window["t_ns"] < warmup_end_ns + int(3e9)]
            q_end = q_window[q_window["t_ns"] >= producers_stop_ns - int(3e9)]
            depth_start = q_start["messages_ready"].mean() if not q_start.empty else 0.0
            depth_end = q_end["messages_ready"].mean() if not q_end.empty else 0.0
            depth_growth = max(0.0, depth_end - depth_start)
            allowed_growth = sustain.depth_growth_max * offered_mean * duration_s
            cond2_depth = depth_growth <= allowed_growth

    # Condition 3: latency p99 <= p99_max_ms
    lats = latency_stats(run)
    p99 = lats.get("p99")
    cond3_lat = (p99 is not None) and (p99 <= sustain.p99_max_ms)

    # Condition 4: error ratio <= error_ratio_max (0.001)
    total_sent = len(run.pub)
    errors = len(run.pub[run.pub["outcome"] != 1]) if not run.pub.empty else 0
    error_ratio = (errors / total_sent) if total_sent > 0 else 0.0
    cond4_error = error_ratio <= sustain.error_ratio_max

    # Condition 5: not client-limited
    from rmqbench.metrics.flags import run_flags

    flags = run_flags(run)
    cond5_client = "client_limited" not in flags

    sustainable = bool(cond1_ratio and cond2_depth and cond3_lat and cond4_error and cond5_client)

    details = {
        "consumed_ratio": consumed_ratio,
        "cond1_ratio": cond1_ratio,
        "depth_growth": depth_growth,
        "cond2_depth": cond2_depth,
        "p99_ms": p99,
        "cond3_lat": cond3_lat,
        "error_ratio": error_ratio,
        "cond4_error": cond4_error,
        "cond5_client": cond5_client,
    }
    return sustainable, details


def peak_sustainable(config_rows: pd.DataFrame, sustain: SustainSpec) -> pd.DataFrame:
    """Find peak sustainable rate per series via sequential scan stopping at first failure."""
    results: list[dict[str, Any]] = []

    group_cols = [c for c in ["experiment", "series_label"] if c in config_rows.columns]
    if not group_cols:
        group_cols = ["series_label"] if "series_label" in config_rows.columns else []

    groups = config_rows.groupby(group_cols, as_index=False) if group_cols else [(None, config_rows)]

    for name, group in groups:
        sorted_group = group.sort_values("rate_total_target")
        peak = None
        first_failing = None
        knee_found = False

        for _, row in sorted_group.iterrows():
            rate = float(row["rate_total_target"])
            is_sust = bool(row["sustainable_config"])

            if is_sust:
                if first_failing is None:
                    peak = rate
            else:
                if first_failing is None:
                    first_failing = rate
                    if peak is not None:
                        knee_found = True
                    break

        res_dict = {
            "peak_sustainable": peak,
            "first_failing_rate": first_failing,
            "knee_found": knee_found,
        }
        if isinstance(name, tuple):
            for col, val in zip(group_cols, name):
                res_dict[col] = val
        elif group_cols:
            res_dict[group_cols[0]] = name

        results.append(res_dict)

    return pd.DataFrame(results)
