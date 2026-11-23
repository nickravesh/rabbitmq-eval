"""Fault-timeline figures (§6.4 `fig_fault_timeline_<experiment>_<label>`, `fig_e3_disk_alarm_timeline`)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import pandas as pd

from rmqbench.plots.fig_e3 import representative
from rmqbench.plots.style import read_table, CAPTION, OUTAGE_ALPHA, PALETTE, apply_style, caption, save

SOURCES = ["timeseries.csv", "runs.csv"]


def _num(v: Any) -> float | None:
    return None if v is None or pd.isna(v) else float(v)


def fault_timeline(processed: Path, out: Path, experiment: str, label: str, name: str,
                   title_prefix: str) -> dict[str, Any]:
    """Two stacked panels on x = seconds relative to t_f: rates (top), queue depth (bottom).
    Representative rep (median t_drained_s) bold, others faint; outage band and recovery lines of
    the representative rep; text box with its reliability numbers."""
    ts = read_table(processed / "timeseries.csv")
    runs = read_table(processed / "runs.csv")
    if ts.empty or runs.empty:
        return {"status": "skipped: timeseries.csv has no rows"}
    ts = ts[(ts["experiment"] == experiment) & (ts["label"] == label)]
    r = runs[(runs["experiment"] == experiment) & (runs["label"] == label)]
    if ts.empty:
        return {"status": f"skipped: no runs for {experiment}/{label}"}
    rep_id = representative(r, "t_drained_s") or representative(r, "outage_s")
    rep = r[r["run_id"] == rep_id].iloc[0] if rep_id else None
    apply_style()
    fig, (a1, a2) = plt.subplots(2, 1, sharex=True, gridspec_kw={"height_ratios": [2, 1]})
    fig.subplots_adjust(left=0.08, right=0.72, top=0.86, bottom=0.2, hspace=0.08)
    for run_id, g in ts.groupby("run_id"):
        g = g.sort_values("t_rel_fault_s")
        bold = run_id == rep_id
        kw = {"linewidth": 2 if bold else 1, "alpha": 1.0 if bold else 0.25}
        # consumed underneath (wider), published on top: both stay visible when they coincide
        a1.plot(g["t_rel_fault_s"], g["consumed"], color=PALETTE["consumed"],
                **{**kw, "linewidth": kw["linewidth"] + 2})
        a1.plot(g["t_rel_fault_s"], g["published"], color=PALETTE["published"], **kw)
        a2.plot(g["t_rel_fault_s"], g["depth"], color=PALETTE["depth"], **kw)
    for a in (a1, a2):
        a.axvline(0, color=PALETTE["fault"], linestyle="--", linewidth=2)
    lines = []
    if rep is not None:
        s, e = _num(rep.get("outage_start_s")), _num(rep.get("outage_end_s"))
        if s is not None:
            end = e if e is not None else (s + (_num(rep.get("outage_censored_s")) or 0))
            for a in (a1, a2):
                a.axvspan(s, end, color=PALETTE["outage"], alpha=OUTAGE_ALPHA, linewidth=0)
        skip = {"t_recovered_s": bool(rep.get("no_dip") is True or str(rep.get("no_dip")) == "True"),
                "t_drained_s": bool(rep.get("no_backlog") is True or str(rep.get("no_backlog")) == "True")}
        for key, color, style, lab in (("t_consume_resumed_s", PALETTE["resume"], "-", "consume resumed"),
                                       ("t_recovered_s", "#E69F00", ":", "throughput recovered"),
                                       ("t_drained_s", PALETTE["drained"], ":", "backlog drained")):
            v = _num(rep.get(key))
            if v is not None and not skip.get(key):
                for a in (a1, a2):
                    a.axvline(v, color=color, linestyle=style, linewidth=2)
                lines.append(plt.Line2D([], [], color=color, linestyle=style, label=f"{lab} ({v:.1f} s)"))
        dr = _num(rep.get("delivery_ratio"))
        outage = _num(rep.get("outage_s"))
        dr_txt = "n/a" if dr is None else f"{dr:.4f}"
        outage_txt = "n/a" if outage is None else f"{outage:.2f} s"
        confirms_on = _truthy(rep.get("confirms", True))
        lost_line = (f"lost: {_fmt(rep.get('lost'))}" if confirms_on
                     else f"undelivered: {_fmt(rep.get('lost_unconfirmed_mode'))}\n  (no confirms)")
        box = (f"representative rep\n{lost_line}\nunknown: {_fmt(rep.get('unknown'))}\n"
               f"duplicates: {_fmt(rep.get('duplicates'))}\ndelivery ratio: {dr_txt}\noutage: {outage_txt}")
        fig.text(0.74, 0.30, box, fontsize=11, va="center", family="monospace",
                 bbox={"facecolor": "white", "edgecolor": "#999999"})
    handles = [plt.Line2D([], [], color=PALETTE["published"], label="published (confirmed)"),
               plt.Line2D([], [], color=PALETTE["consumed"], label="consumed"),
               plt.Line2D([], [], color=PALETTE["fault"], linestyle="--", label="fault"),
               plt.Rectangle((0, 0), 1, 1, color=PALETTE["outage"], alpha=OUTAGE_ALPHA, label="client-visible outage"),
               *lines]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.73, 0.89), frameon=False, fontsize=10)
    a1.set_ylabel("msg/s")
    a2.set_ylabel("queue depth")
    a2.set_xlabel("seconds relative to the fault")
    n_valid = int(r["valid"].fillna(False).astype(bool).sum())
    title = title_prefix
    if rep is not None and _truthy(rep.get("fault_invisible")):
        title += "\npublishers never noticed the fault"
    elif rep is not None and _num(rep.get("outage_s")) is not None:
        title += f"\nclients saw a {float(rep['outage_s']):.1f}-s publish outage"
    elif rep is not None and _num(rep.get("client_reconnect_s")) is not None:
        title += f"\nclients reconnected after {float(rep['client_reconnect_s']):.1f} s (no confirms: outage not measurable)"
    fig.suptitle(title, fontsize=15)
    caption(fig, CAPTION, f"{experiment} / {label}: {n_valid} valid reps; bold = representative rep {rep_id} "
            "(median t_drained). Lines show that rep's recovery moments.")
    paths = save(fig, name, out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": [experiment]}


def fig_e3_disk_alarm_timeline(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """One file per queue type: fig_e3_disk_alarm_timeline_<queue type>."""
    exp = (experiments or ["e3_disk_alarm_single"])[0]
    results = []
    for qt in ("classic", "quorum"):
        results.append(fault_timeline(processed, out, exp, f"{qt}-disk-alarm", f"fig_e3_disk_alarm_timeline_{qt}",
                                      f"Disk-free alarm, {qt} queue"))
    ok = [r for r in results if r["status"] == "ok"]
    if not ok:
        return results[0]
    return {"status": "ok", "files": [f for r in ok for f in r["files"]], "experiments": [exp]}


# ---------------------------------------------------------------------------------------------
# Phase 5: E5-E7 fault figures (§6.4)

FAULT_EXPERIMENTS = ["e5_broker_crash_single", "e6_leader_kill_cluster3", "e6_quorum_loss_cluster3",
                     "e7_consumer_crash_single"]
_TITLES = {
    "e5_broker_crash_single": "Broker crash (SIGKILL, restart at +20 s)",
    "e6_leader_kill_cluster3": "Cluster: home/leader node killed (restart at +30 s)",
    "e6_quorum_loss_cluster3": "Cluster: quorum lost (2 of 3 nodes killed)",
    "e7_consumer_crash_single": "Consumer crash (replacement at +10 s)",
}
_SHORT = {"e5_broker_crash_single": "E5 crash", "e6_leader_kill_cluster3": "E6 leader kill",
          "e6_quorum_loss_cluster3": "E6 quorum loss", "e7_consumer_crash_single": "E7 consumer crash"}


def _truthy(v: Any) -> bool:
    return v is True or str(v).strip().lower() in ("true", "1", "1.0")


def config_name(row: Any, multiline: bool = True) -> str:
    """Readable fault-configuration name: experiment, queue type, and (E5) durability settings."""
    sep = "\n" if multiline else ", "
    parts = [_SHORT.get(row["experiment"], row["experiment"]), str(row["queue_type"])]
    if row["experiment"] == "e5_broker_crash_single":
        parts.append("persistent" if _truthy(row.get("persistent")) else "transient")
        parts.append("confirms" if _truthy(row.get("confirms")) else "no confirms")
    return sep.join(parts)


def _fault_frame(processed: Path, name: str, experiments: list[str] | None) -> pd.DataFrame:
    df = read_table(processed / name)
    if df.empty:
        return df
    return df[df["experiment"].isin(experiments or FAULT_EXPERIMENTS)]


def fig_fault_timelines(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """`fig_fault_timeline_<experiment>_<label>`: one file per E5-E7 fault configuration."""
    runs = _fault_frame(processed, "runs.csv", experiments)
    if runs.empty:
        return {"status": "skipped: no fault runs"}
    files, exps = [], []
    for (exp, label), _ in runs.groupby(["experiment", "label"], sort=True):
        title = _TITLES.get(exp, exp)
        r = runs[(runs["experiment"] == exp) & (runs["label"] == label)].iloc[0]
        sub = config_name(r, multiline=False).split(", ", 1)[1]
        res = fault_timeline(processed, out, exp, label, f"fig_fault_timeline_{exp}_{label}", f"{title}, {sub}")
        if res["status"] == "ok":
            files += res["files"]
            exps.append(exp)
    if not files:
        return {"status": "skipped: no timeseries for the fault runs"}
    return {"status": "ok", "files": files, "experiments": sorted(set(exps))}


# metric -> (axis title, censoring column(s) meaning "never")
_BOX = [("outage_s", "client-visible outage (s)", ("never_resumed",)),
        ("t_recovered_s", "time to throughput recovery (s)", ("never_recovered",)),
        ("t_drained_s", "time until backlog drained (s)", ())]


def fig_recovery_boxplots(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """Three panels (outage, recovered, drained) sharing the y axis = fault configuration; box + points;
    censored reps (`never_*`) drawn as triangles at the right edge; "n/a" where a metric does not apply
    (outage without confirms, DEV-014)."""
    runs = _fault_frame(processed, "runs.csv", experiments)
    if runs.empty:
        return {"status": "skipped: no fault runs"}
    runs = runs[runs["valid"].fillna(False).astype(bool)].copy()
    if runs.empty:
        return {"status": "skipped: no valid fault runs"}
    runs["cfg"] = [config_name(r, multiline=False) for _, r in runs.iterrows()]
    runs["_o"] = runs["experiment"].map(lambda e: FAULT_EXPERIMENTS.index(e) if e in FAULT_EXPERIMENTS else 99)
    order = list(runs.sort_values(["_o", "cfg"])["cfg"].drop_duplicates())[::-1]  # first config on top
    apply_style()
    fig, axes = plt.subplots(1, 3, sharey=True)
    fig.subplots_adjust(left=0.30, right=0.98, top=0.86, bottom=0.17, wspace=0.12)
    colors = [series_color_for(runs[runs["cfg"] == c].iloc[0]) for c in order]
    for ax, (metric, ttl, never_cols) in zip(axes, _BOX):
        data = [runs[runs["cfg"] == c][metric].dropna().astype(float).tolist() for c in order]
        top = max([max(d) for d in data if d] + [1.0]) * 1.15
        ax.boxplot([d if d else [float("nan")] for d in data], positions=range(len(order)), widths=0.5,
                   orientation="horizontal", showfliers=False, medianprops={"color": "black"})
        for i, (c, d) in enumerate(zip(order, data)):
            ax.scatter(d, [i] * len(d), color=colors[i], zorder=3, s=40)
            g = runs[runs["cfg"] == c]
            n_never = int(sum(any(_truthy(row.get(nc)) for nc in never_cols) for _, row in g.iterrows()))
            if metric == "t_drained_s":  # null without no_backlog = never drained
                n_never = int((g["t_drained_s"].isna() & ~g["no_backlog"].map(_truthy)).sum())
            if n_never:
                ax.scatter([top] * n_never, [i] * n_never, marker=">", color=colors[i], s=80, zorder=4,
                           edgecolors="black")
            if metric == "outage_s" and not d and not n_never:
                ax.text(top * 0.02, i, "n/a (no confirms)", va="center", fontsize=9, color="#555555")
        ax.set_xlim(0, top * 1.08)
        ax.set_title(ttl, fontsize=13)
        ax.set_xlabel("seconds after the fault", fontsize=12)
    axes[0].set_yticks(range(len(order)))
    axes[0].set_yticklabels(order, fontsize=10)
    fig.suptitle("Recovery after each fault (► = never within the run)", fontsize=16)
    caption(fig, CAPTION, "Valid reps per fault configuration; box = median and quartiles, dots = reps. "
            "Recovery metrics as defined in §5.5, relative to the fault instant.")
    paths = save(fig, "fig_recovery_boxplots", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": sorted(runs["experiment"].unique())}


def series_color_for(row: Any) -> str:
    return PALETTE.get(f"{row['queue_type']}-{row['topology']}", "#000000")


def _fmt(v: Any, digits: int = 0) -> str:
    if v is None or pd.isna(v):
        return "n/a"
    return f"{float(v):.{digits}f}" if digits else f"{int(round(float(v)))}"


def fig_reliability_table(processed: Path, out: Path, experiments: list[str] | None = None) -> dict[str, Any]:
    """Rendered table from reliability.csv (medians over reps): rows = fault configurations; cells with
    lost > 0 shaded red. Confirms-off configurations show undelivered messages instead of `lost`."""
    rel = _fault_frame(processed, "reliability.csv", experiments)
    if rel.empty:
        return {"status": "skipped: reliability.csv has no fault rows"}
    rel = rel.copy()
    rel["_order"] = rel["experiment"].map(lambda e: FAULT_EXPERIMENTS.index(e) if e in FAULT_EXPERIMENTS else 99)
    rel = rel.sort_values(["_order", "label"])
    cols = ["configuration", "reps", "sent", "acked", "lost", "unknown\n(delivered)", "unknown\n(undelivered)",
            "duplicates", "delivery\nratio"]
    cells, shade = [], []
    for _, r in rel.iterrows():
        confirms = _truthy(r.get("confirms"))
        lost = r.get("lost_median") if confirms else r.get("lost_unconfirmed_mode_median")
        lost_txt = _fmt(lost) + ("" if confirms or lost is None or pd.isna(lost) else " *")
        cells.append([config_name(r, multiline=False), f"{int(r['n_used'])}/{int(r['n_reps'])}",
                      _fmt(r.get("sent_median")), _fmt(r.get("acked_median")) if confirms else "(no confirms)",
                      lost_txt, _fmt(r.get("unknown_delivered_median")), _fmt(r.get("unknown_undelivered_median")),
                      _fmt(r.get("duplicates_median")), _fmt(r.get("delivery_ratio_median"), 4)])
        shade.append(confirms and lost is not None and not pd.isna(lost) and float(lost) > 0)
    apply_style()
    fig, ax = plt.subplots()
    fig.subplots_adjust(left=0.02, right=0.98, top=0.88, bottom=0.16)
    ax.axis("off")
    tbl = ax.table(cellText=cells, colLabels=cols, loc="upper center", cellLoc="center",
                   colWidths=[0.30, 0.06, 0.08, 0.10, 0.08, 0.10, 0.10, 0.09, 0.09])
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(10)
    tbl.scale(1, 2.6 if len(cells) <= 8 else 2.0)
    for (i, j), cell in tbl.get_celld().items():
        if i == 0:
            cell.set_facecolor("#EEEEEE")
            cell.set_text_props(weight="bold")
        elif shade[i - 1] and j == 4:
            cell.set_facecolor(PALETTE["outage"])
            cell.set_alpha(0.35)
        if j == 0 and i > 0:
            cell.set_text_props(ha="left")
            cell.PAD = 0.02
    fig.suptitle("Delivery reliability by fault configuration (median over reps)", fontsize=16)
    caption(fig, CAPTION, "lost = confirmed but never delivered (judged after the drain); unknown = no confirm "
            "before the connection died (never counted as lost); * = confirms off: undelivered (the producer "
            "cannot know), not 'lost'. Red = lost > 0.")
    paths = save(fig, "fig_reliability_table", out)
    return {"status": "ok", "files": [str(p) for p in paths], "experiments": sorted(rel["experiment"].unique())}
