"""Figure style of §6.3: 16:9 at 200 dpi, PNG + SVG, Okabe-Ito palette, mandatory caption."""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

FIGSIZE = (12, 6.75)
DPI = 200
CAPTION = ("Relative comparison on a single laptop (Docker Desktop VM), RabbitMQ 4.4.1; "
           "not absolute performance.")

# Okabe-Ito, identical in every figure (§6.3)
PALETTE = {
    "classic-single": "#0072B2",
    "quorum-single": "#D55E00",
    "quorum-cluster3": "#009E73",
    "classic-cluster3": "#56B4E9",  # not listed in §6.3; Okabe-Ito sky blue for completeness
    "published": "#0072B2",
    "consumed": "#E69F00",
    "depth": "#999999",
    "outage": "#D55E00",
    "fault": "#000000",
    "resume": "#009E73",
    "drained": "#CC79A7",
    "reference": "#999999",
}
OUTAGE_ALPHA = 0.15
TRANSIENT_HATCH = "//"
LINESTYLES = {"p50": "-", "p95": "--", "p99": ":"}


def series_color(queue_type: str, topology: str) -> str:
    return PALETTE.get(f"{queue_type}-{topology}", "#000000")


def apply_style() -> None:
    """rcParams: font >= 14 pt, line width 2, marker size 7, grid alpha 0.25."""
    plt.rcParams.update({
        "figure.figsize": FIGSIZE,
        "figure.dpi": 100,
        "savefig.dpi": DPI,
        "font.size": 14,
        "axes.titlesize": 16,
        "axes.labelsize": 14,
        "xtick.labelsize": 14,
        "ytick.labelsize": 14,
        "legend.fontsize": 14,
        "lines.linewidth": 2,
        "lines.markersize": 7,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "svg.fonttype": "none",
    })


def caption(fig: plt.Figure, text: str = CAPTION, footnote: str | None = None) -> None:
    """Mandatory caption (and optional footnote, e.g. n valid reps per point) at the bottom."""
    full = text if not footnote else f"{text}\n{footnote}"
    fig.text(0.01, 0.01, full, ha="left", va="bottom", fontsize=11, color="#333333", wrap=True)


def save(fig: plt.Figure, name: str, out_dir: Path | str = "results/figures") -> list[Path]:
    """Write ``<name>.png`` (200 dpi) and ``<name>.svg``; returns both paths."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    paths = [out / f"{name}.png", out / f"{name}.svg"]
    # Byte-stable output: no timestamps, fixed SVG id salt (re-rendering unchanged data changes no file).
    fig.savefig(paths[0], dpi=DPI, metadata={"Software": None})
    with plt.rc_context({"svg.hashsalt": "rmqbench"}):
        fig.savefig(paths[1], metadata={"Date": None, "Creator": None})
    plt.close(fig)
    return paths


def read_table(path: Path | str):
    """A processed table, or an empty DataFrame when the file is missing or has no rows yet."""
    import pandas as pd

    p = Path(path)
    if not p.exists() or p.stat().st_size == 0:
        return pd.DataFrame()
    try:
        return pd.read_csv(p)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()
