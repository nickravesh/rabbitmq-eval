"""Validity flagging rules and client limitation detection (FL1-FL4)."""

from __future__ import annotations

from typing import TYPE_CHECKING
import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

FATAL_FLAGS = {
    "unexpected_messages",
    "drain_incomplete",
    "missing_logs",
    "broker_crashed_unplanned",
    "corrupted_records",
    "run_failed",
}


def is_valid(flags: list[str]) -> bool:
    """Return True if no fatal invalidating flags are present."""
    return not any(f in FATAL_FLAGS for f in flags)


def run_flags(run: RunData) -> list[str]:
    """Compute run validity flags per §5.6 and §7.1 FL1-FL4."""
    flags: list[str] = []

    # 1. Drain incomplete check
    if run.meta.get("drain_status") != "complete":
        flags.append("drain_incomplete")

    # 2. Unexpected messages check
    if not run.deliv.empty:
        if run.pub.empty:
            flags.append("unexpected_messages")
        else:
            pub_keys = set(zip(run.pub["producer_id"], run.pub["seq"]))
            deliv_keys = set(zip(run.deliv["producer_id"], run.deliv["seq"]))
            unexpected = deliv_keys - pub_keys
            if len(unexpected) > 0:
                flags.append("unexpected_messages")

    # 3. Client limitation check (FL1, FL2, FL3)
    if not run.workers.empty:
        t_marks = run.meta.get("t_marks", {})
        warmup_end_ns = t_marks.get("warmup_end_ns", 0)
        producers_stop_ns = t_marks.get("producers_stop_ns", int(1e18))

        w_window = run.workers[
            (run.workers["t_ns"] >= warmup_end_ns) & (run.workers["t_ns"] < producers_stop_ns)
        ]
        if w_window.empty:
            w_window = run.workers

        producers = w_window[w_window["role"] == "producer"]
        if not producers.empty:
            # FL1: Producer CPU saturation (mean >= 85%)
            mean_cpu = producers.groupby("worker_id")["cpu_pct"].mean()
            if (mean_cpu >= 85.0).any():
                if "client_limited" not in flags:
                    flags.append("client_limited")

            # FL2 & FL3: Pacer lag with low inflight
            max_inflight = float(
                run.meta.get("spec", {}).get("workload", {}).get("max_inflight", 500)
            )
            # Check pacer_lag_ms_max >= 50 in >= 20% of bins
            high_lag_mask = producers["pacer_lag_ms_max"] >= 50.0
            if len(producers) > 0 and (high_lag_mask.sum() / len(producers)) >= 0.20:
                # If inflight was capped in high lag bins (>= 0.9 * max_inflight), it's broker-limited backpressure.
                # If inflight was low (< 0.9 * max_inflight), it is client-limited!
                high_lag_inflight = producers.loc[high_lag_mask, "inflight"].mean()
                if high_lag_inflight < 0.9 * max_inflight:
                    if "client_limited" not in flags:
                        flags.append("client_limited")

        # Bench CPU saturated check
        if (run.workers["cpu_pct"] >= 95.0).any():
            if "bench_cpu_saturated" not in flags:
                flags.append("bench_cpu_saturated")

    # 4. Sampler gaps check
    if not run.queue.empty and len(run.queue) > 1:
        dt = np.diff(run.queue["t_ns"].values) / 1e9
        if (dt > 5.0).any():
            flags.append("sampler_gaps")

    return flags
