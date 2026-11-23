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
    fig.subplots_adjust(left=0.08, right=0.72, top=0.88, bottom=0.2, hspace=0.08)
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
        box = (f"representative rep\nlost: {rep.get('lost')}\nunknown: {rep.get('unknown')}\n"
               f"duplicates: {rep.get('duplicates')}\ndelivery ratio: {dr_txt}\noutage: {outage_txt}")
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
    if rep is not None and _num(rep.get("outage_s")) is not None:
        title += f": clients saw a {float(rep['outage_s']):.1f}-s outage (representative rep)"
    fig.suptitle(title, fontsize=16)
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
