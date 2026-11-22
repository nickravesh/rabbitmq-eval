"""Figure id -> generator, and `rmqbench figures` (§6.4): writes results/figures/figures_index.csv."""

from __future__ import annotations

import datetime as _dt
import os
from pathlib import Path
from typing import Any, Callable

import pandas as pd

from rmqbench.plots import fig_e2

FigureFn = Callable[..., dict[str, Any]]

# Figures are added here as their experiments are built (Phase 4: E1-E3, Phase 5: fault figures).
FIGURE_REGISTRY: dict[str, tuple[FigureFn, list[str]]] = {
    "fig_e2_latency_vs_load": (fig_e2.fig_e2_latency_vs_load, fig_e2.SOURCES),
}


def render_figures(
    only: str | None = None,
    experiments: list[str] | None = None,
    processed: Path | str = "results/processed",
    out: Path | str = "results/figures",
) -> list[dict[str, Any]]:
    processed, out = Path(processed), Path(out)
    ids = [only] if only else list(FIGURE_REGISTRY)
    rows = []
    for fid in ids:
        if fid not in FIGURE_REGISTRY:
            raise KeyError(f"unknown figure id {fid!r}; known: {sorted(FIGURE_REGISTRY)}")
        fn, sources = FIGURE_REGISTRY[fid]
        res = fn(processed, out, experiments=experiments)
        rows.append({
            "figure": fid,
            "status": res["status"],
            "files": ";".join(res.get("files", [])),
            "source_tables": ";".join(sources),
            "experiments": ";".join(res.get("experiments", [])),
            "generated_utc": _dt.datetime.now(_dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "git_commit": os.getenv("RMQ_GIT_COMMIT") or None,
        })
    idx = out / "figures_index.csv"
    out.mkdir(parents=True, exist_ok=True)
    new = pd.DataFrame(rows)
    if idx.exists():
        old = pd.read_csv(idx)
        new = pd.concat([old[~old["figure"].isin(new["figure"])], new], ignore_index=True)
    new.to_csv(idx, index=False)
    return rows
