"""Nearest-rank percentiles and coordinated omission latency calculation (L1-L4)."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any
import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData


def percentile_nearest_rank(values: np.ndarray | list[float], p: float) -> float | None:
    """Compute nearest-rank percentile per §5.2.

    Returns None if:
    - Sample size N < 100 for p >= 99.0
    - Sample size N < 1000 for p >= 99.9
    - Array is empty
    """
    arr = np.asarray(values, dtype=float)
    arr = arr[~np.isnan(arr)]
    n = len(arr)
    if n == 0:
        return None

    if p >= 99.9 and n < 1000:
        return None
    if p >= 99.0 and n < 100:
        return None

    sorted_arr = np.sort(arr)
    # 1-based index k = ceil(p / 100.0 * n)
    k = math.ceil(round((p / 100.0) * n, 9))
    idx = max(0, min(k - 1, n - 1))
    return float(sorted_arr[idx])


nearest_rank_percentile = percentile_nearest_rank


def latency_stats(run: RunData) -> dict[str, Any]:
    """Calculate end-to-end and coordinated omission latency statistics in milliseconds."""
    deliv = run.deliv
    t_marks = run.meta.get("t_marks", {})
    warmup_end_ns = t_marks.get("warmup_end_ns", 0)
    producers_stop_ns = t_marks.get("producers_stop_ns", int(1e18))

    # Measurement window W: [warmup_end_ns, producers_stop_ns)
    if not deliv.empty:
        w_deliv = deliv[(deliv["t_send_ns"] >= warmup_end_ns) & (deliv["t_send_ns"] < producers_stop_ns)]
        if w_deliv.empty:
            w_deliv = deliv
    else:
        w_deliv = deliv

    if w_deliv.empty:
        return {
            "p50": None,
            "p95": None,
            "p99": None,
            "p999": None,
            "max": None,
            "min": None,
            "co_p99": None,
            "confirm_p50": None,
            "confirm_p99": None,
            "n": 0,
        }

    # E2E Latency: t_recv_ns - t_send_ns (in ms)
    lat_e2e_ms = (w_deliv["t_recv_ns"].values - w_deliv["t_send_ns"].values) / 1e6
    n = len(lat_e2e_ms)

    p50 = percentile_nearest_rank(lat_e2e_ms, 50.0)
    p95 = percentile_nearest_rank(lat_e2e_ms, 95.0)
    p99 = percentile_nearest_rank(lat_e2e_ms, 99.0)
    p999 = percentile_nearest_rank(lat_e2e_ms, 99.9)
    max_lat = float(np.max(lat_e2e_ms)) if n > 0 else None
    min_lat = float(np.min(lat_e2e_ms)) if n > 0 else None

    # Coordinated omission latency: t_recv_ns - t_intended_ns
    co_p99 = None
    if not run.pub.empty:
        merged = pd.merge(
            w_deliv,
            run.pub[["producer_id", "seq", "t_intended_ns"]],
            on=["producer_id", "seq"],
            how="inner",
        )
        if not merged.empty:
            lat_co_ms = (merged["t_recv_ns"].values - merged["t_intended_ns"].values) / 1e6
            co_p99 = percentile_nearest_rank(lat_co_ms, 99.0)

    # Publisher confirms latency: t_confirm_ns - t_send_ns
    confirm_p50 = None
    confirm_p99 = None
    if not run.pub.empty:
        confirmed = run.pub[run.pub["t_confirm_ns"] > run.pub["t_send_ns"]]
        if not confirmed.empty:
            conf_ms = (confirmed["t_confirm_ns"].values - confirmed["t_send_ns"].values) / 1e6
            confirm_p50 = percentile_nearest_rank(conf_ms, 50.0)
            confirm_p99 = percentile_nearest_rank(conf_ms, 99.0)

    return {
        "p50": p50,
        "p95": p95,
        "p99": p99,
        "p999": p999,
        "max": max_lat,
        "min": min_lat,
        "co_p99": co_p99,
        "confirm_p50": confirm_p50,
        "confirm_p99": confirm_p99,
        "n": n,
    }


def pooled_cdf(runs: list[RunData], n_points: int = 2000) -> pd.DataFrame:
    """Pool latencies across runs and generate CDF points."""
    all_lats: list[float] = []
    for r in runs:
        if not r.deliv.empty:
            lats = (r.deliv["t_recv_ns"].values - r.deliv["t_send_ns"].values) / 1e6
            all_lats.extend(lats)
    if not all_lats:
        return pd.DataFrame({"latency_ms": [], "cdf": []})
    sorted_lats = np.sort(all_lats)
    quantiles = np.linspace(0.0, 1.0, min(n_points, len(sorted_lats)))
    points = np.quantile(sorted_lats, quantiles)
    return pd.DataFrame({"latency_ms": points, "cdf": quantiles})
