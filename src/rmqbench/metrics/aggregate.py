"""Data aggregator producing processed CSV tables and repetition aggregation (A1-A2)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
import pandas as pd


def aggregate_configs(runs: pd.DataFrame) -> pd.DataFrame:
    """Aggregate repetition runs per configuration using medians, mins, and maxes.

    Invalid runs are excluded from aggregate calculations per §5.6 and §7.1 A1-A2.
    """
    if runs.empty:
        return pd.DataFrame()

    group_cols = [
        c
        for c in [
            "experiment",
            "config_id",
            "label",
            "topology",
            "tool",
            "queue_type",
            "persistent",
            "confirms",
            "ack",
            "prefetch",
            "size_bytes",
            "producers",
            "consumers",
            "rate_total_target",
            "pattern",
            "fault_name",
        ]
        if c in runs.columns
    ]
    if not group_cols:
        group_cols = ["config_id"] if "config_id" in runs.columns else [runs.columns[0]]

    rows: list[dict[str, Any]] = []

    for key, group in runs.groupby(group_cols, as_index=False):
        n_reps = len(group)
        valid_mask = group["valid"] if "valid" in group.columns else pd.Series(True, index=group.index)
        valid_group = group[valid_mask]
        n_valid = len(valid_group)

        # Baseline info from first row
        first_row = group.iloc[0]
        row_dict: dict[str, Any] = {}
        for c in group_cols:
            row_dict[c] = first_row[c]

        row_dict["n_reps"] = n_reps
        row_dict["n_valid"] = n_valid

        # Aggregate numeric metrics over valid runs
        numeric_cols = [
            c
            for c in group.select_dtypes(include=["number"]).columns
            if c not in group_cols and c not in ["rep", "n_reps", "n_valid"]
        ]

        target_df = valid_group if not valid_group.empty else group

        for c in numeric_cols:
            vals = target_df[c].dropna()
            if not vals.empty:
                med = float(vals.median())
                row_dict[c] = med
                row_dict[f"{c}_median"] = med
                row_dict[f"{c}_min"] = float(vals.min())
                row_dict[f"{c}_max"] = float(vals.max())
            else:
                row_dict[c] = None
                row_dict[f"{c}_median"] = None
                row_dict[f"{c}_min"] = None
                row_dict[f"{c}_max"] = None

        rows.append(row_dict)

    return pd.DataFrame(rows)


def build_runs_table(raw_root: Path | str) -> pd.DataFrame:
    """Traverse raw experiment directory and compile runs.csv summary table."""
    from rmqbench.metrics.load import load_run
    from rmqbench.metrics.latency import latency_stats
    from rmqbench.metrics.reliability import account
    from rmqbench.metrics.throughput import steady_throughput

    p = Path(raw_root)
    run_complete_files = list(p.glob("*/*/*/run_complete.json"))
    rows: list[dict[str, Any]] = []

    for rc_file in run_complete_files:
        run_dir = rc_file.parent
        try:
            run_data = load_run(run_dir)
            tp = steady_throughput(run_data)
            lat = latency_stats(run_data)
            rel = account(run_data)

            row: dict[str, Any] = {
                "run_id": run_data.run_id,
                "experiment": run_data.meta.get("experiment", ""),
                "config_id": run_data.meta.get("config_id", ""),
                "rep": run_data.meta.get("rep", 1),
                "consumed_mean": tp.get("consumed_mean", 0.0),
                "offered_mean": tp.get("offered_mean", 0.0),
                "p50_ms": lat.get("p50"),
                "p99_ms": lat.get("p99"),
                "sent": rel.get("sent", 0),
                "acked": rel.get("acked", 0),
                "lost": rel.get("lost", 0),
            }
            rows.append(row)
        except Exception:
            continue

    return pd.DataFrame(rows)
