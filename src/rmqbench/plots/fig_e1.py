"""E1 figures (§6.4): PerfTest peak throughput by message size."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from rmqbench.plots.style import read_table, CAPTION, TRANSIENT_HATCH, apply_style, caption, save, series_color

SIZES = [128, 1024, 16384, 131072]
SOURCES = ["perftest.csv"]


def _size_label(b: int) -> str:
    return f"{b // 1024} KB" if b >= 1024 else f"{b} B"


def _load(processed: Path, experiments: list[str]) -> pd.DataFrame:
    p = processed / "perftest.csv"
    if not p.exists():
        return pd.DataFrame()
    df = read_table(p)
    return df[df["experiment"].isin(experiments)] if not df.empty else df


def _bars(ax, groups: list[tuple[str, pd.DataFrame, str, bool]], col: str, lo: str, hi: str) -> None:
    x = np.arange(len(SIZES))
    width = 0.8 / max(1, len(groups))
    for i, (label, g, color, transient) in enumerate(groups):
        g = g.set_index("size_bytes").reindex(SIZES)
        y = g[col].to_numpy(float)
        err = [y - g[lo].to_numpy(float), g[hi].to_numpy(float) - y]
        ax.bar(x + (i - (len(groups) - 1) / 2) * width, y, width, label=label, color="white" if transient else color,
               edgecolor=color, hatch=TRANSIENT_HATCH if transient else None, linewidth=2,
               yerr=err, error_kw={"ecolor": "#333333", "capsize": 4, "elinewidth": 1.5})
    ax.set_xticks(x, [_size_label(s) for s in SIZES])
    ax.set_xlabel("message size")


def fig_e1_peak_throughput_by_size(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    exps = experiments or ["e1_peak_throughput_single"]
    df = _load(processed, exps)
    if df.empty:
        return {"status": f"skipped: no PerfTest rows for {exps}"}
    groups = []
    for qt, pers in (("classic", True), ("classic", False), ("quorum", True)):
        g = df[(df["queue_type"] == qt) & (df["persistent"] == pers) & (df["topology"] == "single")]
        if not g.empty:
            groups.append((f"{qt} {'persistent' if pers else 'transient'}", g, series_color(qt, "single"), not pers))
    apply_style()
    fig, (a1, a2) = plt.subplots(1, 2)
    fig.subplots_adjust(left=0.08, right=0.98, top=0.83, bottom=0.25, wspace=0.25)
    _bars(a1, groups, "recv_rate_median", "recv_rate_min", "recv_rate_max")
    a1.set_ylabel("receive rate (msg/s)")
    _bars(a2, groups, "mb_s_median", "mb_s_min", "mb_s_max")
    a2.set_ylabel("payload throughput (MB/s)")
    a1.legend(loc="upper right", frameon=False, fontsize=12)
    # takeaway from the data: classic-persistent vs quorum at 1 KB
    c = df[(df.queue_type == "classic") & (df.persistent == True) & (df.size_bytes == 1024)]["recv_rate_median"]  # noqa: E712
    q = df[(df.queue_type == "quorum") & (df.size_bytes == 1024) & (df.topology == "single")]["recv_rate_median"]
    title = "Peak throughput by message size (PerfTest 2P/2C, unthrottled)"
    if len(c) and len(q) and q.iloc[0]:
        title = f"At 1 KB, classic (persistent) delivers {c.iloc[0] / q.iloc[0]:.1f}x the msg/s of quorum (single node)"
    fig.suptitle(title, fontsize=16)
    n = ", ".join(f"{r.queue_type}/{'P' if r.persistent else 'T'}/{_size_label(int(r.size_bytes))}={int(r.n_reps)}"
                  for r in df.itertuples())
    caption(fig, CAPTION, f"Bars: median over reps; error bars: min-max. n reps: {n}")
    paths = save(fig, "fig_e1_peak_throughput_by_size", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}


def fig_e1_cluster_vs_single(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    exps = experiments or ["e1_peak_throughput_single", "e1_peak_throughput_cluster3"]
    df = _load(processed, exps)
    q = df[df["queue_type"] == "quorum"] if not df.empty else df
    if q.empty or q["topology"].nunique() < 2:
        return {"status": "skipped: needs quorum PerfTest rows for single and cluster3"}
    groups = [(f"quorum {t}", q[q["topology"] == t], series_color("quorum", t), False) for t in ("single", "cluster3")]
    apply_style()
    fig, ax = plt.subplots()
    fig.subplots_adjust(left=0.08, right=0.98, top=0.86, bottom=0.25)
    _bars(ax, groups, "recv_rate_median", "recv_rate_min", "recv_rate_max")
    ax.set_ylabel("receive rate (msg/s)")
    ax.legend(frameon=False)
    s = q[(q.topology == "single") & (q.size_bytes == 1024)]["recv_rate_median"]
    c = q[(q.topology == "cluster3") & (q.size_bytes == 1024)]["recv_rate_median"]
    title = "Replication cost of a 3-node quorum queue"
    if len(s) and len(c) and s.iloc[0]:
        title += f": at 1 KB the cluster reaches {c.iloc[0] / s.iloc[0]:.0%} of the single-node rate"
    fig.suptitle(title, fontsize=16)
    caption(fig, CAPTION, "Bars: median over reps; error bars: min-max.")
    paths = save(fig, "fig_e1_cluster_vs_single", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}
