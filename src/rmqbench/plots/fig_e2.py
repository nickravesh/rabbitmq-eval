"""E2 figures (§6.4): latency vs offered load."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from rmqbench.plots.style import CAPTION, LINESTYLES, apply_style, caption, save, series_color

E2_EXPERIMENTS = ["e2_latency_vs_load_single", "e2_latency_vs_load_cluster3"]
PANELS = [("classic", "single"), ("quorum", "single"), ("quorum", "cluster3")]
SOURCES = ["configs.csv", "peak_sustainable.csv"]


def _fmt_rate(v: float | None) -> str:
    return "n/a" if v is None or pd.isna(v) else f"{v:,.0f}"


def _takeaway(peaks: dict[tuple[str, str], float | None]) -> str:
    """Title generated from the data (§6.3): peak sustainable rate per series."""
    parts = [f"{q}-{t}: {_fmt_rate(peaks.get((q, t)))} msg/s" for q, t in PANELS if (q, t) in peaks]
    if not parts:
        return "Latency vs offered load (no sustainable rate determined)"
    return "Peak sustainable rate - " + "; ".join(parts)


def fig_e2_latency_vs_load(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """1 x 3 panels (classic-single, quorum-single, quorum-cluster3); x = offered rate, y = latency (log, shared);
    p50 solid, p95 dashed, p99 dotted (median of per-run values), min-max error bars on p99, grey line at
    peak_sustainable, hollow markers for client-limited points."""
    exps = experiments or E2_EXPERIMENTS
    configs = pd.read_csv(processed / "configs.csv")
    peaks_df = pd.read_csv(processed / "peak_sustainable.csv") if (processed / "peak_sustainable.csv").exists() \
        else pd.DataFrame()
    c = configs[configs["experiment"].isin(exps) & configs["fault_name"].isna() & (configs["tool"] == "harness")]
    c = c[c["n_valid"] > 0]
    if c.empty:
        return {"status": f"skipped: no valid steady configs in {exps}"}

    apply_style()
    fig, axes = plt.subplots(1, 3, sharey=True, sharex=True)
    fig.subplots_adjust(left=0.07, right=0.98, top=0.78, bottom=0.24, wspace=0.08)
    peaks: dict[tuple[str, str], float | None] = {}
    footnotes = []
    all_lat = []
    for ax, (qt, topo) in zip(axes, PANELS):
        ax.set_title(f"{qt} - {topo}")
        ax.set_xlabel("offered rate (msg/s)")
        g = c[(c["queue_type"] == qt) & (c["topology"] == topo)]
        if g.empty:
            ax.text(0.5, 0.5, "no data", transform=ax.transAxes, ha="center", va="center", color="#777777")
            continue
        color = series_color(qt, topo)
        # one line set per series in the panel (normally exactly one)
        for label, s in g.groupby("series_label"):
            s = s.sort_values("rate_total_target")
            x = s["offered_mean_median"].fillna(s["rate_total_target"]).to_numpy(float)
            hollow = s.get("n_hollow", pd.Series(0, index=s.index)).fillna(0).to_numpy() > 0
            for p in ("p50", "p95", "p99"):
                y = s[f"{p}_ms_median"].to_numpy(float)
                all_lat.extend(y[~np.isnan(y)].tolist())
                ax.plot(x, y, LINESTYLES[p], color=color)
                face = np.where(hollow, "white", color)
                ax.scatter(x, y, s=49, facecolors=face, edgecolors=color, zorder=3)
            y99 = s["p99_ms_median"].to_numpy(float)
            lo = y99 - s["p99_ms_min"].to_numpy(float)
            hi = s["p99_ms_max"].to_numpy(float) - y99
            ax.errorbar(x, y99, yerr=[lo, hi], fmt="none", ecolor=color, elinewidth=1.5, capsize=4)
            pk = None
            if not peaks_df.empty:
                m = peaks_df[(peaks_df["series_label"] == label)]
                if not m.empty and not pd.isna(m["peak_sustainable"].iloc[0]):
                    pk = float(m["peak_sustainable"].iloc[0])
            peaks[(qt, topo)] = pk
            if pk is not None:
                ax.axvline(pk, color="#999999", linewidth=2, zorder=0)
                ax.text(pk, 1.0, " peak sustainable", transform=ax.get_xaxis_transform(), color="#777777",
                        fontsize=11, va="top")
            footnotes.append(f"{qt}-{topo}: n valid reps per point = "
                             + ", ".join(str(int(n)) for n in s["n_valid"]))
    axes[0].xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v / 1000:g}k" if v else "0"))
    axes[0].set_ylabel("end-to-end latency (ms)")
    axes[0].set_yscale("log")
    if all_lat:
        axes[0].set_ylim(min(all_lat) / 1.5, max(all_lat) * 1.5)
    handles = [plt.Line2D([], [], color="#333333", linestyle=LINESTYLES[p], label=f"{p} (median of reps)")
               for p in ("p50", "p95", "p99")]
    handles.append(plt.Line2D([], [], color="#333333", marker="o", markerfacecolor="white", linestyle="none",
                              label="hollow: client-limited"))
    fig.legend(handles=handles, loc="upper center", ncol=4, frameon=False, bbox_to_anchor=(0.5, 0.935), fontsize=12)
    fig.suptitle(_takeaway(peaks), fontsize=16, y=0.99)
    note = "; ".join(footnotes) + f". Error bars: p99 min-max over valid reps. Source: {', '.join(exps)}."
    caption(fig, CAPTION, note)
    paths = save(fig, "fig_e2_latency_vs_load", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}
