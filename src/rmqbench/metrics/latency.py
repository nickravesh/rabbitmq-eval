"""Latency metrics (§5.2): nearest-rank percentiles, CO-corrected latency, confirm latency, pooled CDF."""

from __future__ import annotations

from fractions import Fraction
import math
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from rmqbench.metrics.load import OUTCOME_ACKED, first_deliveries, run_times

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

# Percentiles drawn on CDF figures (§5.2); 0 = minimum, 100 = maximum.
CDF_PERCENTILES = [0, 1, 2, 5, 10, 20, 30, 40, 50, 60, 70, 80, 90, 95, 98, 99, 99.5, 99.9, 99.95, 99.99, 100]


def min_n_for(p: float) -> int:
    """Minimum sample size for percentile p (§5.0: p99 needs 100, p99.9 needs 1000).

    The same rule generalised for the CDF tail points: p >= 99 needs ceil(100 / (100 - p)).
    """
    if p >= 100 or p < 99:
        return 1
    return math.ceil(round(100.0 / (100.0 - p), 9))


def percentile_nearest_rank(values: np.ndarray | list[float], p: float) -> float | None:
    """Value at 1-based index ceil(p/100 * N) of the sorted values; no interpolation.

    Returns ``None`` for an empty sample and when N is below the minimum of ``min_n_for``.
    """
    arr = np.asarray(values, dtype=float)
    arr = arr[~np.isnan(arr)]
    n = arr.size
    if n == 0 or not (0 < p <= 100) or n < min_n_for(p):
        return None
    k = math.ceil(Fraction(str(p)) * n / 100)  # exact arithmetic: no float rounding at the boundary
    k = min(max(k, 1), n)
    return float(np.partition(arr, k - 1)[k - 1])


nearest_rank_percentile = percentile_nearest_rank


def window_latencies(run: RunData) -> pd.DataFrame:
    """First deliveries whose t_send lies in W, with lat_e2e_ms and lat_co_ms columns."""
    t = run_times(run)
    fd = first_deliveries(run.deliv)
    if fd.empty:
        return pd.DataFrame({"lat_e2e_ms": pd.Series(dtype=float), "lat_co_ms": pd.Series(dtype=float)})
    w = fd[(fd["t_send_ns"] >= t.w_start) & (fd["t_send_ns"] < t.w_end)]
    w = w.merge(run.pub[["producer_id", "seq", "t_intended_ns"]], on=["producer_id", "seq"], how="left")
    e2e = (w["t_recv_ns"].to_numpy(np.int64) - w["t_send_ns"].to_numpy(np.int64)) / 1e6
    co = (w["t_recv_ns"].to_numpy(np.float64) - w["t_intended_ns"].to_numpy(np.float64)) / 1e6
    return pd.DataFrame({"lat_e2e_ms": e2e, "lat_co_ms": co})


def latency_stats(run: RunData) -> dict[str, Any]:
    """p50, p95, p99, p999, max of lat_e2e; co_p99; confirm_p50/p99; n (all in ms) over W."""
    t = run_times(run)
    lat = window_latencies(run)
    e2e = lat["lat_e2e_ms"].to_numpy()
    co = lat["lat_co_ms"].to_numpy()

    pub = run.pub
    acked = pub[(pub["outcome"] == OUTCOME_ACKED) & (pub["t_send_ns"] >= t.w_start) & (pub["t_send_ns"] < t.w_end)]
    conf = (acked["t_confirm_ns"].to_numpy(np.int64) - acked["t_send_ns"].to_numpy(np.int64)) / 1e6

    return {
        "p50": percentile_nearest_rank(e2e, 50),
        "p95": percentile_nearest_rank(e2e, 95),
        "p99": percentile_nearest_rank(e2e, 99),
        "p999": percentile_nearest_rank(e2e, 99.9),
        "max": float(e2e.max()) if e2e.size else None,
        "min": float(e2e.min()) if e2e.size else None,
        "co_p99": percentile_nearest_rank(co, 99),
        "confirm_p50": percentile_nearest_rank(conf, 50),
        "confirm_p99": percentile_nearest_rank(conf, 99),
        "n": int(e2e.size),
    }


def pooled_cdf(runs: list[RunData], n_points: int | None = None) -> pd.DataFrame:
    """CDF points from the pooled raw lat_e2e samples of several runs (label figures "pooled").

    Values at the fixed percentile list of §5.2, keeping only those the pooled sample size
    supports. ``n_points`` is accepted for signature compatibility and ignored.
    """
    samples = [window_latencies(r)["lat_e2e_ms"].to_numpy() for r in runs]
    pooled = np.concatenate(samples) if samples else np.array([], dtype=float)
    rows = []
    n = pooled.size
    for p in CDF_PERCENTILES:
        if n == 0:
            break
        if p == 0:
            v = float(pooled.min())
        else:
            v = percentile_nearest_rank(pooled, p)
        if v is not None:
            rows.append({"percentile": float(p), "fraction": p / 100.0, "latency_ms": v, "n": n})
    return pd.DataFrame(rows, columns=["percentile", "fraction", "latency_ms", "n"])
