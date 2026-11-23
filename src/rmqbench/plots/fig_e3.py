"""E3 figures (§6.4): burst / overload time series and concurrency bars."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from rmqbench.plots.style import read_table, CAPTION, PALETTE, apply_style, caption, save, series_color

BURST_EXP = "e3_burst_overload_single"
CONC_EXP = "e3_concurrency_single"
QTYPES = ["classic", "quorum"]


def representative(runs: pd.DataFrame, metric: str) -> str | None:
    """The valid rep whose metric is the median of the valid reps (lower median for even n) (§6.4)."""
    v = runs[runs["valid"].fillna(False).astype(bool)].dropna(subset=[metric]).sort_values(metric)
    if v.empty:
        return None
    return str(v["run_id"].iloc[(len(v) - 1) // 2])


def _timeseries_fig(processed: Path, out: Path, variant: str, xcol: str, name: str, xlabel: str,
                    experiments: list[str] | None) -> dict[str, Any]:
    exps = experiments or [BURST_EXP]
    ts_path = processed / "timeseries.csv"
    if not ts_path.exists():
        return {"status": "skipped: timeseries.csv missing"}
    ts = read_table(ts_path)
    runs = read_table(processed / "runs.csv")
    if ts.empty or runs.empty:
        return {"status": "skipped: timeseries.csv has no rows"}
    ts = ts[ts["experiment"].isin(exps) & ts["label"].astype(str).str.startswith(variant)]
    runs = runs[runs["experiment"].isin(exps) & runs["label"].astype(str).str.startswith(variant)]
    if ts.empty:
        return {"status": f"skipped: no {variant} runs in {exps}"}
    apply_style()
    fig, axes = plt.subplots(3, 2, sharex=True, sharey="row")
    fig.subplots_adjust(left=0.1, right=0.98, top=0.86, bottom=0.2, hspace=0.12, wspace=0.06)
    notes = []
    summary = {}
    for j, qt in enumerate(QTYPES):
        r = runs[runs["queue_type"] == qt]
        rep_id = representative(r, "p99_ms")
        axes[0, j].set_title(qt)
        for run_id, g in ts[ts["queue_type"] == qt].groupby("run_id"):
            g = g.dropna(subset=[xcol]).sort_values(xcol)
            bold = run_id == rep_id
            kw = {"linewidth": 2 if bold else 1, "alpha": 1.0 if bold else 0.3}
            x = g[xcol]
            axes[0, j].plot(x, g["published"], color=PALETTE["published"], **kw)
            axes[0, j].plot(x, g["consumed"], color=PALETTE["consumed"], **kw)
            axes[1, j].plot(x, g["depth"], color=PALETTE["depth"], **kw)
            axes[2, j].plot(x, g["p99_ms"], color=series_color(qt, "single"), **kw)
            if bold:
                # takeaway over the event only: burst window + 10 s (burst), production period (overload)
                ev = g[(g[xcol] >= 0) & (g[xcol] < 20)] if variant == "burst" else g
                summary[qt] = (float(ev["depth"].max()), float(ev["p99_ms"].max()))
        n_valid = int(r["valid"].fillna(False).astype(bool).sum())
        notes.append(f"{qt}: {n_valid} valid reps, bold = representative rep {rep_id}")
        if variant == "burst":
            for a in axes[:, j]:
                a.axvspan(0, 10, color="#999999", alpha=0.12, linewidth=0)
    axes[0, 0].set_ylabel("msg/s")
    axes[1, 0].set_ylabel("queue depth")
    axes[2, 0].set_ylabel("p99 latency (ms)")
    axes[2, 0].set_yscale("log")
    for a in axes[2]:
        a.set_xlabel(xlabel)
    axes[0, 0].legend(handles=[plt.Line2D([], [], color=PALETTE["published"], label="published (confirmed)"),
                               plt.Line2D([], [], color=PALETTE["consumed"], label="consumed")],
                      frameon=False, fontsize=11, loc="upper left")
    title = {"burst": "Burst x5 for 10 s", "overload": "Overload: 3000 msg/s offered, 1000 msg/s capacity"}[variant]
    if summary:
        title += ": peak depth " + ", ".join(f"{q} {d:,.0f}" for q, (d, _) in summary.items())
        if variant == "burst":
            title += "; peak p99 " + ", ".join(f"{q} {p:,.0f} ms" for q, (_, p) in summary.items())
    fig.suptitle(title, fontsize=14)
    caption(fig, CAPTION, "Per-second values; rolling p99 = nearest-rank p99 of first deliveries received in each second. "
            + "; ".join(notes))
    paths = save(fig, name, out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}


def fig_e3_burst_timeseries(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    return _timeseries_fig(processed, out, "burst", "t_rel_burst_s", "fig_e3_burst_timeseries",
                           "seconds relative to the burst start (grey: burst)", experiments)


def fig_e3_overload_timeseries(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    return _timeseries_fig(processed, out, "overload", "second", "fig_e3_overload_timeseries",
                           "seconds since t_start", experiments)


def fig_e3_concurrency(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    exps = experiments or [CONC_EXP]
    c = read_table(processed / "configs.csv")
    if c.empty:
        return {"status": "skipped: configs.csv empty"}
    c = c[c["experiment"].isin(exps) & (c["n_valid"] > 0)].copy()
    if c.empty:
        return {"status": f"skipped: no valid configs in {exps}"}
    shapes = ["1P1C", "4P4C", "4P1C"]
    apply_style()
    fig, (a1, a2) = plt.subplots(1, 2)
    fig.subplots_adjust(left=0.08, right=0.98, top=0.85, bottom=0.25, wspace=0.25)
    x = np.arange(len(shapes))
    for i, qt in enumerate(QTYPES):
        g = c[c["queue_type"] == qt].assign(shape=lambda d: d["label"].str.split("-").str[0]).set_index("shape")
        g = g.reindex(shapes)
        color = series_color(qt, "single")
        for ax, m in ((a1, "consumed_mean"), (a2, "p99_ms")):
            y = g[f"{m}_median"].to_numpy(float)
            err = [y - g[f"{m}_min"].to_numpy(float), g[f"{m}_max"].to_numpy(float) - y]
            hollow = g.get("n_hollow", pd.Series(0, index=g.index)).fillna(0).to_numpy() > 0
            ax.bar(x + (i - 0.5) * 0.38, y, 0.38, color=[("white" if h else color) for h in hollow],
                   edgecolor=color, linewidth=2, yerr=err, label=qt,
                   error_kw={"ecolor": "#333333", "capsize": 4, "elinewidth": 1.5})
    for ax in (a1, a2):
        ax.set_xticks(x, ["1P/1C", "4P/4C", "4P/1C (fan-in)"])
    a1.set_ylabel("consumed (msg/s)")
    a2.set_ylabel("p99 latency (ms)")
    a1.legend(frameon=False)
    p99 = c.set_index("label")["p99_ms_median"]
    title = "Concurrency shape at 2000 msg/s"
    if "4P1C-quorum" in p99 and "1P1C-quorum" in p99 and p99["1P1C-quorum"]:
        title += f": quorum fan-in 4P/1C p99 = {p99['4P1C-quorum'] / p99['1P1C-quorum']:.1f}x of 1P/1C"
    fig.suptitle(title, fontsize=16)
    caption(fig, CAPTION, "Bars: median over valid reps; error bars: min-max; hollow: client-limited. n valid: "
            + ", ".join(f"{r.label}={int(r.n_valid)}" for r in c.itertuples()))
    paths = save(fig, "fig_e3_concurrency", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}
