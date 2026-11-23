"""E2 figures (§6.4): latency vs offered load."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from rmqbench.plots.style import read_table, CAPTION, LINESTYLES, apply_style, caption, save, series_color

E2_EXPERIMENTS = ["e2_latency_vs_load_single", "e2_latency_vs_load_cluster3"]
PANELS = [("classic", "single"), ("quorum", "single"), ("quorum", "cluster3")]
SOURCES = ["configs.csv", "peak_sustainable.csv"]


def _fmt_rate(v: float | None) -> str:
    return "n/a" if v is None or pd.isna(v) else f"{v:,.0f}"


def _takeaway(peaks: dict[tuple[str, str], float | None],
              tested_max: dict[tuple[str, str], float] | None = None) -> str:
    """Title generated from the data (§6.3): peak sustainable rate per series. A peak equal to the
    highest tested rate is a lower bound, not a measured limit, and is shown as such."""
    tested_max = tested_max or {}

    def one(q: str, t: str) -> str:
        pk, mx = peaks.get((q, t)), tested_max.get((q, t))
        if pk is not None and mx is not None and not pd.isna(pk) and pk >= mx:
            return f"{q}-{t}: \u2265 {_fmt_rate(pk)}*"
        return f"{q}-{t}: {_fmt_rate(pk)}"

    parts = [one(q, t) for q, t in PANELS if (q, t) in peaks]
    star = any(p.endswith("*") for p in parts)
    if not parts:
        return "Latency vs offered load (no sustainable rate determined)"
    head = "Peak sustainable rate, msg/s" + (" (* = highest rate tested; limit not reached)" if star else "")
    return head + "\n" + "; ".join(parts)


def fig_e2_latency_vs_load(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """1 x 3 panels (classic-single, quorum-single, quorum-cluster3); x = offered rate, y = latency (log, shared);
    p50 solid, p95 dashed, p99 dotted (median of per-run values), min-max error bars on p99, grey line at
    peak_sustainable, hollow markers for client-limited points."""
    exps = experiments or E2_EXPERIMENTS
    configs = read_table(processed / "configs.csv")
    if configs.empty:
        return {"status": "skipped: configs.csv empty"}
    peaks_df = read_table(processed / "peak_sustainable.csv") if (processed / "peak_sustainable.csv").exists() \
        else pd.DataFrame()
    c = configs[configs["experiment"].isin(exps) & configs["fault_name"].isna() & (configs["tool"] == "harness")]
    c = c[c["n_valid"] > 0]
    if c.empty:
        return {"status": f"skipped: no valid steady configs in {exps}"}

    apply_style()
    fig, axes = plt.subplots(1, 3, sharey=True, sharex=True)
    fig.subplots_adjust(left=0.07, right=0.98, top=0.76, bottom=0.24, wspace=0.08)
    peaks: dict[tuple[str, str], float | None] = {}
    footnotes = []
    all_lat = []
    tested_max: dict[tuple[str, str], float] = {}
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
            tested_max[(qt, topo)] = float(s["rate_total_target"].max())
            if pk is not None:
                ax.axvline(pk, color="#999999", linewidth=2, zorder=0)
                lo, hi = ax.get_xlim()
                left_half = pk < lo + 0.5 * (hi - lo)  # keep the label inside its own panel
                ax.text(pk, 0.99, " peak sustainable" if left_half else "peak sustainable ",
                        transform=ax.get_xaxis_transform(), color="#777777", fontsize=11, va="top",
                        ha="left" if left_half else "right")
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
    fig.legend(handles=handles, loc="upper center", ncol=4, frameon=False, bbox_to_anchor=(0.5, 0.885), fontsize=12)
    fig.suptitle(_takeaway(peaks, tested_max), fontsize=16, y=0.99)
    note = "; ".join(footnotes) + f". Error bars: p99 min-max over valid reps. Source: {', '.join(exps)}."
    caption(fig, CAPTION, note)
    paths = save(fig, "fig_e2_latency_vs_load", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}


def _e2_configs(processed: Path, exps: list[str]) -> pd.DataFrame:
    c = read_table(processed / "configs.csv")
    if c.empty:
        return c
    c = c[c["experiment"].isin(exps) & c["fault_name"].isna() & (c["tool"] == "harness") & (c["n_valid"] > 0)]
    return c.sort_values("rate_total_target")


def fig_e2_throughput_vs_offered(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """x = offered, y = consumed (msg/s); diagonal = ideal; one line per series."""
    exps = experiments or E2_EXPERIMENTS
    c = _e2_configs(processed, exps)
    if c.empty:
        return {"status": f"skipped: no valid steady configs in {exps}"}
    apply_style()
    fig, ax = plt.subplots()
    fig.subplots_adjust(left=0.09, right=0.98, top=0.88, bottom=0.22)
    top = float(np.nanmax(c["offered_mean_median"].fillna(c["rate_total_target"])))
    ax.plot([0, top], [0, top], color="#999999", linestyle="--", linewidth=1.5, label="ideal (consumed = offered)")
    shortfall = []
    for (qt, topo), g in c.groupby(["queue_type", "topology"]):
        color = series_color(qt, topo)
        x = g["offered_mean_median"].fillna(g["rate_total_target"]).to_numpy(float)
        y = g["consumed_mean_median"].to_numpy(float)
        hollow = g.get("n_hollow", pd.Series(0, index=g.index)).fillna(0).to_numpy() > 0
        ax.plot(x, y, "-", color=color, label=f"{qt} - {topo}")
        ax.scatter(x, y, s=49, facecolors=np.where(hollow, "white", color), edgecolors=color, zorder=3)
        ax.errorbar(x, y, yerr=[y - g["consumed_mean_min"].to_numpy(float), g["consumed_mean_max"].to_numpy(float) - y],
                    fmt="none", ecolor=color, capsize=4, elinewidth=1.5)
        worst = np.nanmin(y / x) if len(x) else np.nan
        shortfall.append(f"{qt}-{topo} min consumed/offered {worst:.0%}")
    ax.set_xlabel("offered rate (msg/s)")
    ax.set_ylabel("consumed rate (msg/s)")
    ax.legend(frameon=False)
    fig.suptitle("Throughput vs offered load: " + "; ".join(shortfall), fontsize=15)
    caption(fig, CAPTION, f"Median of per-run window means; error bars min-max; hollow: client-limited. Source: {', '.join(exps)}.")
    paths = save(fig, "fig_e2_throughput_vs_offered", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}


def fig_e2_latency_cdf(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """Pooled CDF at the highest rate that is sustainable for all series; log x, tail-stretched y."""
    exps = experiments or E2_EXPERIMENTS
    cdf_path = processed / "latency_cdf.csv"
    if not cdf_path.exists():
        return {"status": "skipped: latency_cdf.csv missing"}
    cdf = read_table(cdf_path)
    if cdf.empty:
        return {"status": "skipped: latency_cdf.csv has no rows"}
    cdf = cdf[cdf["experiment"].isin(exps)]
    c = _e2_configs(processed, exps)
    if cdf.empty or c.empty:
        return {"status": f"skipped: no pooled samples for {exps}"}
    ok = c[c["sustainable_config"] == True]  # noqa: E712
    series = c.groupby(["queue_type", "topology"]).size().index.tolist()
    common = None
    for s in series:
        rates = set(ok[(ok.queue_type == s[0]) & (ok.topology == s[1])]["rate_total_target"])
        common = rates if common is None else common & rates
    rate = max(common) if common else float(c["rate_total_target"].min())
    apply_style()
    fig, ax = plt.subplots()
    fig.subplots_adjust(left=0.1, right=0.98, top=0.84, bottom=0.22)
    p99s = []
    for qt, topo in series:
        cfg = c[(c.queue_type == qt) & (c.topology == topo) & (c.rate_total_target == rate)]
        if cfg.empty:
            continue
        pts = cdf[cdf["config_id"].isin(cfg["config_id"]) & cdf["experiment"].isin(cfg["experiment"])]
        pts = pts.sort_values("percentile")
        y = 1 - pts["percentile"] / 100.0
        ax.plot(pts["latency_ms"], y.clip(lower=1e-5), "-o", color=series_color(qt, topo), markersize=5,
                label=f"{qt} - {topo} (n = {int(pts['n'].iloc[0]):,}, {int(pts['n_reps'].iloc[0])} reps pooled)")
        p = pts[pts["percentile"] == 99]
        if not p.empty:
            p99s.append(f"{qt}-{topo} p99 {float(p['latency_ms'].iloc[0]):.1f} ms")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.invert_yaxis()
    ticks = [1, 0.5, 0.1, 0.01, 0.001, 0.0001]
    ax.set_yticks(ticks, ["0", "50 %", "90 %", "99 %", "99.9 %", "99.99 %"])
    ax.set_ylabel("fraction of messages <= x")
    ax.set_xlabel("end-to-end latency (ms, log)")
    ax.legend(frameon=False, fontsize=12)
    fig.suptitle(f"Latency distribution at {rate:,.0f} msg/s (pooled)\n" + "; ".join(p99s), fontsize=15)
    caption(fig, CAPTION, "Pooled raw samples of all valid reps; nearest-rank values at the §5.2 percentile list.")
    paths = save(fig, "fig_e2_latency_cdf", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}


def fig_e2_resources(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """Broker CPU % (left) and broker memory MiB (right, dashed) vs offered rate, per series."""
    exps = experiments or E2_EXPERIMENTS
    c = _e2_configs(processed, exps)
    if c.empty or c["broker_cpu_pct_mean_median"].isna().all():
        return {"status": f"skipped: no resource data in {exps}"}
    apply_style()
    fig, ax = plt.subplots()
    fig.subplots_adjust(left=0.09, right=0.9, top=0.88, bottom=0.22)
    ax2 = ax.twinx()
    for (qt, topo), g in c.groupby(["queue_type", "topology"]):
        color = series_color(qt, topo)
        x = g["offered_mean_median"].fillna(g["rate_total_target"])
        ax.plot(x, g["broker_cpu_pct_mean_median"], "-o", color=color, label=f"{qt} - {topo} CPU")
        ax2.plot(x, g["broker_mem_peak_mib_median"], "--s", color=color, label=f"{qt} - {topo} memory")
    ax.set_xlabel("offered rate (msg/s)")
    ax.set_ylabel("broker CPU % (median; 100 % = 1 core)")
    ax2.set_ylabel("broker memory peak (MiB, dashed)")
    ax2.grid(False)
    ax.legend(loc="upper left", frameon=False, fontsize=12)
    top = c.loc[c["rate_total_target"].idxmax()]
    fig.suptitle(f"Broker cost: {top['broker_cpu_pct_mean_median']:.0f} % CPU at {top['rate_total_target']:,.0f} msg/s "
                 f"({top['queue_type']}-{top['topology']})", fontsize=15)
    caption(fig, CAPTION, "Cluster: CPU and memory summed over the three nodes.")
    paths = save(fig, "fig_e2_resources", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": exps}
