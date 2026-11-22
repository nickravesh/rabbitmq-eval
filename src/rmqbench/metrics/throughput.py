"""Throughput metrics (§5.1): per-second series, window means, sustainability, peak sustainable rate."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from rmqbench.metrics.load import (
    NS,
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_RETURNED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    config_of,
    first_deliveries,
    median_or_none,
    queue_depth,
    run_times,
)
from rmqbench.spec import SustainSpec

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

SERIES = ["offered", "published", "consumed", "consumed_all"]


def _bins(t_ns: pd.Series | np.ndarray, t0: int) -> np.ndarray:
    """Bin index k = floor((t - t0) / 1 s); bin k = [k, k+1) relative seconds."""
    arr = np.asarray(t_ns, dtype=np.int64)
    return np.floor_divide(arr - t0, NS)


def bin_rates(run: RunData) -> pd.DataFrame:
    """Per-second offered, published, consumed (first deliveries) and consumed_all; index = second."""
    t = run_times(run)
    confirms = bool((config_of(run).get("workload") or {}).get("confirms", True))
    pub, deliv = run.pub, run.deliv

    parts: dict[str, np.ndarray] = {"offered": _bins(pub["t_send_ns"], t.t0)}
    if confirms:
        acked = pub[pub["outcome"] == OUTCOME_ACKED]
        parts["published"] = _bins(acked["t_confirm_ns"], t.t0)
    else:
        unc = pub[pub["outcome"] == OUTCOME_UNCONFIRMED]
        parts["published"] = _bins(unc["t_send_ns"], t.t0)
    parts["consumed"] = _bins(first_deliveries(deliv)["t_recv_ns"], t.t0)
    parts["consumed_all"] = _bins(deliv["t_recv_ns"], t.t0)

    ends = [t.t_stop, t.t_drain or 0]
    for arr in parts.values():
        if arr.size:
            ends.append(t.t0 + int(arr.max() + 1) * NS)
    n_bins = max(1, int(np.ceil((max(ends) - t.t0) / NS)))
    idx = pd.RangeIndex(n_bins, name="second")
    out = pd.DataFrame(0, index=idx, columns=SERIES, dtype="int64")
    for name, arr in parts.items():
        arr = arr[(arr >= 0) & (arr < n_bins)]
        if arr.size:
            out[name] = np.bincount(arr, minlength=n_bins)
    return out


def window_bins(run: RunData) -> tuple[int, int]:
    """Bins [k_start, k_end) of the measured window W (steady runs)."""
    t = run_times(run)
    if t.duration_s is None:
        raise ValueError(f"run {run.run_id} has no measured window (fault run)")
    k0 = int(np.ceil(t.warmup_s - 1e-9))
    return k0, k0 + int(round(t.duration_s))


def steady_throughput(run: RunData) -> dict[str, float]:
    """offered/published/consumed means over W (msg/s) and consumed_mb_s (payload bytes)."""
    t = run_times(run)
    k0, k1 = window_bins(run)
    b = bin_rates(run)
    w = b.iloc[k0:k1] if k1 <= len(b) else b.reindex(range(k0, k1), fill_value=0)
    size = float((config_of(run).get("workload") or {}).get("size_bytes", 0))
    consumed_mean = float(w["consumed"].sum()) / t.duration_s
    return {
        "offered_mean": float(w["offered"].sum()) / t.duration_s,
        "published_mean": float(w["published"].sum()) / t.duration_s,
        "consumed_mean": consumed_mean,
        "consumed_all_mean": float(w["consumed_all"].sum()) / t.duration_s,
        "consumed_mb_s": consumed_mean * size / 1e6,
    }


def depth_change(run: RunData) -> tuple[float | None, float | None]:
    """depth_start / depth_end: medians of depth samples in the first / last 3 s of W."""
    t = run_times(run)
    d = queue_depth(run)
    if d.empty:
        return None, None
    first = d[(d["t_ns"] >= t.w_start) & (d["t_ns"] < t.w_start + 3 * NS)]["depth"]
    last = d[(d["t_ns"] >= t.w_end - 3 * NS) & (d["t_ns"] < t.w_end)]["depth"]
    return median_or_none(first), median_or_none(last)


def target_rate(run: RunData) -> float:
    """r = rate_total of the resolved config (RATE_SCALE already applied at grid expansion)."""
    return float((config_of(run).get("workload") or {}).get("rate_total", 0.0))


def is_sustainable(
    run: RunData,
    sustain: SustainSpec | None = None,
    flags: list[str] | None = None,
    p99_ms: float | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Run-level sustainability: all five conditions of §5.1."""
    from rmqbench.metrics.flags import run_flags
    from rmqbench.metrics.latency import latency_stats

    if sustain is None:
        sustain = SustainSpec(**(config_of(run).get("sustain") or {}))
    t = run_times(run)
    r = target_rate(run)
    tp = steady_throughput(run)

    c1 = tp["consumed_mean"] >= sustain.min_consumed_ratio * r

    depth_start, depth_end = depth_change(run)
    allowed = sustain.max_depth_growth * r * float(t.duration_s or 0)
    if depth_start is None or depth_end is None:
        growth = None
        c2 = False  # cannot show the backlog is bounded without samples
    else:
        growth = depth_end - depth_start
        c2 = growth <= allowed

    if p99_ms is None:
        p99_ms = latency_stats(run)["p99"]
    c3 = p99_ms is not None and p99_ms <= sustain.max_p99_ms

    oc = run.pub["outcome"]
    sent = len(oc)
    errors = int(oc.isin([OUTCOME_NACKED, OUTCOME_UNKNOWN, OUTCOME_RETURNED]).sum())
    error_ratio = errors / sent if sent else 0.0
    c4 = sent > 0 and error_ratio <= sustain.max_error_ratio

    if flags is None:
        flags = run_flags(run)
    c5 = not ({"client_limited", "bench_cpu_saturated", "above_calibration_cap"} & set(flags))

    ok = bool(c1 and c2 and c3 and c4 and c5)
    return ok, {
        "rate_target": r,
        "consumed_mean": tp["consumed_mean"],
        "c1_consumed": bool(c1),
        "depth_start": depth_start,
        "depth_end": depth_end,
        "depth_growth": growth,
        "depth_growth_allowed": allowed,
        "c2_depth": bool(c2),
        "p99_ms": p99_ms,
        "c3_p99": bool(c3),
        "error_ratio": error_ratio,
        "c4_errors": bool(c4),
        "c5_not_client_limited": bool(c5),
    }


def is_config_sustainable(rep_sustainable: list[bool], majority: float = 0.5) -> bool:
    """A configuration is sustainable iff the fraction of its valid reps that are sustainable > majority."""
    if not rep_sustainable:
        return False
    return sum(bool(s) for s in rep_sustainable) / len(rep_sustainable) > majority


def scan_series(rates: list[float], sustainable: list[bool]) -> dict[str, Any]:
    """Peak sustainable rate of one series: highest rate such that it and every lower rate pass."""
    pairs = sorted(zip(rates, sustainable), key=lambda x: x[0])
    peak = None
    first_failing = None
    for rate, ok in pairs:
        if not ok:
            first_failing = rate
            break
        peak = rate
    return {
        "peak_sustainable": peak,
        "first_failing_rate": first_failing,
        "knee_found": bool(peak is not None and first_failing is not None),
    }


def peak_sustainable(config_rows: pd.DataFrame, sustain: SustainSpec | None = None) -> pd.DataFrame:
    """One row per (experiment, series_label) from configs rows carrying
    ``rate_total_target`` and ``sustainable_config``."""
    cols = ["experiment", "series_label", "peak_sustainable", "first_failing_rate", "knee_found"]
    if config_rows.empty:
        return pd.DataFrame(columns=cols)
    keys = [c for c in ("experiment", "series_label") if c in config_rows.columns]
    rows = []
    for key, g in config_rows.groupby(keys, sort=True, dropna=False):
        key = key if isinstance(key, tuple) else (key,)
        res = scan_series(g["rate_total_target"].astype(float).tolist(), g["sustainable_config"].astype(bool).tolist())
        rows.append({**dict(zip(keys, key)), **res})
    return pd.DataFrame(rows).reindex(columns=cols)
