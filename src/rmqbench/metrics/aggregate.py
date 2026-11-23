"""Processed tables of §6.2: runs.csv, configs.csv, peak_sustainable.csv, reliability.csv,
recovery.csv, perftest.csv and analysis_manifest.json.

Aggregation across repetitions uses median / min / max of per-run values over valid reps;
percentiles are never averaged (D14, test A1).
"""

from __future__ import annotations

import datetime as _dt
import json
import os
from pathlib import Path
import traceback
from typing import Any

import numpy as np
import pandas as pd

from rmqbench.metrics.load import RunData, config_of, load_run

ID_COLS = [
    "experiment", "config_id", "label", "topology", "tool", "queue_type", "persistent", "confirms", "ack",
    "prefetch", "size_bytes", "producers", "consumers", "rate_total_target", "pattern", "fault_name",
]
# Configuration identity without the rate: one series per distinct value (§5.1).
SERIES_COLS = ["topology", "tool", "queue_type", "persistent", "confirms", "ack", "prefetch", "size_bytes",
               "producers", "consumers", "pattern", "fault_name"]

RUNS_COLUMNS = [
    "run_id", "experiment", "config_id", "label", "rep", "topology", "tool", "queue_type", "persistent",
    "confirms", "ack", "prefetch", "size_bytes", "producers", "consumers", "rate_total_target", "pattern",
    "fault_name", "status", "flags", "valid", "offered_mean", "published_mean", "consumed_mean", "consumed_mb_s",
    "sustainable", "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms", "co_p99_ms", "confirm_p50_ms",
    "confirm_p99_ms", "sent", "acked", "nacked", "unknown", "unconfirmed", "returned", "delivered_distinct",
    "lost", "lost_unconfirmed_mode", "unknown_delivered", "unknown_undelivered", "nack_but_delivered",
    "duplicates", "dup_messages", "redelivered_rows", "out_of_order", "delivery_ratio", "drain_status",
    "outage_s", "consume_stall_s", "t_publish_resumed_s", "t_consume_resumed_s", "t_recovered_s",
    "t_drained_s", "client_reconnect_s", "fault_invisible", "never_resumed", "no_dip", "no_backlog",
    "broker_cpu_pct_mean", "broker_mem_peak_mib", "bench_cpu_pct_mean",
]
# Extra columns kept for traceability (not part of the §6.2 list).
EXTRA_COLUMNS = ["series_label", "unexpected", "r1_applicable", "never_recovered", "consume_never_resumed", "outage_censored_s",
                 "outage_start_s", "outage_end_s",
                 "n_latency", "recv_rate_mean", "perftest_coverage", "perftest_lat_median_us", "git_commit", "docker_vm_ncpu",
                 "docker_vm_mem_bytes", "run_dir", "error"]

RELIABILITY_METRICS = ["sent", "acked", "nacked", "lost", "lost_unconfirmed_mode", "unknown_delivered",
                       "unknown_undelivered", "duplicates", "dup_messages", "redelivered_rows", "delivery_ratio"]
RECOVERY_METRICS = ["outage_s", "consume_stall_s", "t_recovered_s", "t_drained_s"]
RECOVERY_COUNTS = ["fault_invisible", "never_resumed", "consume_never_resumed", "never_recovered"]


def _identity(meta: dict[str, Any]) -> dict[str, Any]:
    cfg = meta.get("config") or {}
    wl = cfg.get("workload") or {}
    q = cfg.get("queue") or {}
    fault = cfg.get("fault") or {}
    row = {
        "run_id": meta.get("run_id"),
        "experiment": meta.get("experiment"),
        "config_id": meta.get("config_id"),
        "label": meta.get("label"),
        "rep": meta.get("rep"),
        "topology": cfg.get("topology"),
        "tool": cfg.get("tool", "harness"),
        "queue_type": q.get("type"),
        "persistent": wl.get("persistent"),
        "confirms": wl.get("confirms"),
        "ack": wl.get("ack"),
        "prefetch": wl.get("prefetch"),
        "size_bytes": wl.get("size_bytes"),
        "producers": wl.get("producers"),
        "consumers": wl.get("consumers"),
        "rate_total_target": wl.get("rate_total"),
        "pattern": wl.get("pattern"),
        "fault_name": fault.get("name") if fault else None,
        "git_commit": (meta.get("software") or {}).get("git_commit"),
        "docker_vm_ncpu": ((meta.get("host") or {}).get("docker_vm") or {}).get("ncpu"),
        "docker_vm_mem_bytes": ((meta.get("host") or {}).get("docker_vm") or {}).get("mem_bytes"),
    }
    row["series_label"] = series_label(row)
    return row


def series_label(row: dict[str, Any]) -> str:
    """Readable series name: queue type, topology and every setting that is not a default."""
    parts = [str(row.get("queue_type")), str(row.get("topology"))]
    if row.get("persistent") is False:
        parts.append("transient")
    if row.get("confirms") is False:
        parts.append("noconfirms")
    if row.get("ack") == "auto":
        parts.append("autoack")
    parts.append(f"{row.get('size_bytes')}B")
    parts.append(f"{row.get('producers')}p{row.get('consumers')}c")
    if row.get("pattern") not in (None, "steady"):
        parts.append(str(row.get("pattern")))
    if row.get("fault_name"):
        parts.append(str(row.get("fault_name")))
    return "-".join(parts)


def _resources(run: RunData) -> dict[str, Any]:
    """Broker and bench resource use over the production period [t0, t_stop) from container_stats."""
    from rmqbench.metrics.load import run_times

    c = run.container
    out = {"broker_cpu_pct_mean": None, "broker_mem_peak_mib": None, "bench_cpu_pct_mean": None}
    if c.empty:
        return out
    t = run_times(run)
    c = c[(c["t_ns"] >= t.t0) & (c["t_ns"] < t.t_stop)].copy()
    c["cpu_pct"] = pd.to_numeric(c["cpu_pct"], errors="coerce")
    c["mem_usage_bytes"] = pd.to_numeric(c["mem_usage_bytes"], errors="coerce")
    brokers = c[c["container"].astype(str).str.startswith("rabbit")]
    if not brokers.dropna(subset=["cpu_pct"]).empty:
        # cluster: sum of the nodes' CPU per sample second, then the mean over seconds
        b = brokers.assign(sec=(brokers["t_ns"] - t.t0) // 1_000_000_000)
        out["broker_cpu_pct_mean"] = float(b.groupby("sec")["cpu_pct"].sum(min_count=1).mean())
        out["broker_mem_peak_mib"] = float(b.groupby("sec")["mem_usage_bytes"].sum(min_count=1).max() / 2**20)
    bench = c[c["container"] == "bench"]["cpu_pct"].dropna()
    if not bench.empty:
        out["bench_cpu_pct_mean"] = float(bench.mean())
    return out


def run_row(run_dir: Path, collector: "SeriesCollector | None" = None) -> dict[str, Any]:
    """One runs.csv row (every §6.2 column) for a run directory."""
    from rmqbench.metrics.flags import is_valid, run_flags
    from rmqbench.metrics.latency import latency_stats
    from rmqbench.metrics.recovery import compute_recovery
    from rmqbench.metrics.reliability import account
    from rmqbench.metrics.throughput import is_sustainable, steady_throughput

    rc = json.loads((run_dir / "run_complete.json").read_text(encoding="utf-8"))
    meta = json.loads((run_dir / "meta.json").read_text(encoding="utf-8")) if (run_dir / "meta.json").exists() else {}
    status = rc.get("status", "failed")
    row: dict[str, Any] = {c: None for c in RUNS_COLUMNS + EXTRA_COLUMNS}
    row.update(_identity(meta))
    row.update({"status": status, "run_dir": str(run_dir), "drain_status": rc.get("drain_status")})
    if row["run_id"] is None:
        row["run_id"] = run_dir.name
    stored_flags = list(rc.get("flags") or [])
    if status != "ok":
        row.update({"flags": ";".join(stored_flags), "valid": False, "error": rc.get("error")})
        return row

    run = load_run(run_dir)
    tool = config_of(run).get("tool", "harness")
    if tool == "perftest":
        return _perftest_row(run, run_dir, row, stored_flags)

    acc = account(run)
    flags = sorted(set(stored_flags) | set(run_flags(run, acc)))
    row.update({k: acc.get(k) for k in acc if k in row or k == "unexpected"})
    row["flags"] = ";".join(flags)
    row["valid"] = is_valid(flags, status)

    lat = latency_stats(run)
    row.update({
        "p50_ms": lat["p50"], "p95_ms": lat["p95"], "p99_ms": lat["p99"], "p999_ms": lat["p999"],
        "max_ms": lat["max"], "co_p99_ms": lat["co_p99"], "confirm_p50_ms": lat["confirm_p50"],
        "confirm_p99_ms": lat["confirm_p99"], "n_latency": lat["n"],
    })
    rec = compute_recovery(run)
    if collector is not None:
        collector.add(run, row, rec)
    if rec is None:
        row.update(steady_throughput(run))
        row.pop("consumed_all_mean", None)
        row["sustainable"], _ = is_sustainable(run, flags=flags, p99_ms=lat["p99"])
    else:
        for k in ("outage_s", "consume_stall_s", "t_publish_resumed_s", "t_consume_resumed_s", "t_recovered_s",
                  "t_drained_s", "client_reconnect_s", "fault_invisible", "never_resumed", "no_dip",
                  "no_backlog", "never_recovered", "consume_never_resumed", "outage_censored_s",
                  "outage_start_s", "outage_end_s"):
            row[k] = rec.get(k)
    row.update(_resources(run))
    return row


def _perftest_row(run: RunData, run_dir: Path, row: dict[str, Any], flags: list[str]) -> dict[str, Any]:
    """PerfTest runs: mean recv_rate over seconds >= 15 of its time series (§5.1)."""
    from rmqbench.metrics.flags import is_valid

    ts_path = run_dir / "perftest_timeseries.csv"
    row["flags"] = ";".join(flags)
    row["valid"] = is_valid(flags, row["status"])
    if not ts_path.exists():
        row["valid"] = False
        row["error"] = "perftest_timeseries.csv missing"
        return row
    ts = pd.read_csv(ts_path)
    rate, sent, coverage = perftest_window_rates(ts)
    size = float(row.get("size_bytes") or 0)
    steady = ts[ts["t_s"] > 15.0]
    row["recv_rate_mean"] = rate
    row["consumed_mean"] = rate
    row["consumed_mb_s"] = rate * size / 1e6 if rate is not None else None
    row["offered_mean"] = sent
    row["perftest_coverage"] = coverage
    if "lat_median_us" in steady and steady["lat_median_us"].notna().any():
        row["perftest_lat_median_us"] = float(steady["lat_median_us"].median())
    row.update(_resources(run))
    return row


def perftest_window_rates(ts: pd.DataFrame, start_s: float = 15.0) -> tuple[float | None, float | None, float]:
    """Mean receive/send rate over PerfTest seconds >= start_s (§5.1), weighting each row by the interval it
    covers (time since the previous row). PerfTest skips rows when its reporter stalls; an unweighted mean
    would then over-count the rows that were printed (DEV-009). Returns (recv, send, coverage), where
    coverage = fraction of the window [start_s, last row] with a printed row covering it."""
    t = ts["t_s"].to_numpy(float)
    if t.size == 0:
        return None, None, 0.0
    prev = np.concatenate([[0.0], t[:-1]])
    lo = np.maximum(prev, start_s)
    w = np.clip(t - lo, 0.0, None)
    mask = (t > start_s) & (w > 0)
    if not mask.any():
        return None, None, 0.0
    w = w[mask]
    recv = float(np.sum(ts["recv_rate"].to_numpy(float)[mask] * w) / w.sum())
    send = float(np.sum(ts["send_rate"].to_numpy(float)[mask] * w) / w.sum())
    rows_in_window = int(mask.sum())
    coverage = rows_in_window / max(1.0, float(t[mask].max()) - start_s)
    return recv, send, min(1.0, coverage)


def build_runs_table(raw_root: Path | str, collector: "SeriesCollector | None" = None) -> pd.DataFrame:
    """Every run directory under raw_root (``<exp>/<config>/rep<k>/run_complete.json``) -> runs.csv rows.

    Directories renamed ``*.failed-<n>`` by --retry-failed are history and are not analysed.
    """
    root = Path(raw_root)
    rows = []
    for rc in sorted(root.glob("*/*/rep*/run_complete.json")):
        run_dir = rc.parent
        if ".failed-" in run_dir.name:
            continue
        try:
            rows.append(run_row(run_dir, collector))
        except Exception as e:  # analysis error: keep the row, mark it, never drop it silently
            r = {c: None for c in RUNS_COLUMNS + EXTRA_COLUMNS}
            r.update({"run_id": run_dir.name, "run_dir": str(run_dir), "status": "analysis_error",
                      "valid": False, "error": f"{e!r}\n{traceback.format_exc(limit=3)}"})
            rows.append(r)
    df = pd.DataFrame(rows, columns=RUNS_COLUMNS + EXTRA_COLUMNS)
    return df.sort_values(["experiment", "config_id", "rep"], na_position="last").reset_index(drop=True)


def _numeric_metric_cols(runs: pd.DataFrame) -> list[str]:
    skip = set(ID_COLS) | {"rep", "valid", "sustainable", "docker_vm_ncpu", "docker_vm_mem_bytes"}
    out = []
    for c in runs.columns:
        if c in skip:
            continue
        s = runs[c]
        if s.dtype == bool or s.dropna().map(lambda v: isinstance(v, bool)).all() and s.notna().any():
            continue
        if pd.to_numeric(s, errors="coerce").notna().any():
            out.append(c)
    return out


def _agg(vals: pd.Series) -> tuple[float | None, float | None, float | None]:
    v = pd.to_numeric(vals, errors="coerce").dropna()
    if v.empty:
        return None, None, None
    return float(v.median()), float(v.min()), float(v.max())


def aggregate_configs(runs: pd.DataFrame, majority: float = 0.5) -> pd.DataFrame:
    """configs.csv: identifiers, n_reps, n_valid, median/min/max of every numeric metric over valid reps,
    and sustainable_config (fraction of valid reps sustainable > majority)."""
    if runs.empty:
        return pd.DataFrame()
    keys = [c for c in ["experiment", "config_id"] if c in runs.columns]
    metrics = _numeric_metric_cols(runs)
    rows = []
    for _, g in runs.groupby(keys, sort=True, dropna=False):
        valid = g[g["valid"].fillna(False).astype(bool)] if "valid" in g else g
        first = g.iloc[0]
        row: dict[str, Any] = {c: first[c] for c in ID_COLS + ["series_label"] if c in g.columns}
        row["n_reps"] = int(len(g))
        row["n_valid"] = int(len(valid))
        for c in metrics:
            med, lo, hi = _agg(valid[c])
            row[f"{c}_median"], row[f"{c}_min"], row[f"{c}_max"] = med, lo, hi
        if "flags" in g.columns:
            hollow_flags = ("client_limited", "bench_cpu_saturated", "above_calibration_cap")
            row["n_hollow"] = int(sum(any(f in str(fl).split(";") for f in hollow_flags)
                                      for fl in valid["flags"].fillna("")))
        if "sustainable" in g.columns:
            reps = [bool(x) for x in valid["sustainable"].tolist() if x is not None and not pd.isna(x)]
            row["sustainable_config"] = (sum(reps) / len(reps) > majority) if reps else None
        rows.append(row)
    return pd.DataFrame(rows)


def reliability_table(runs: pd.DataFrame) -> pd.DataFrame:
    """reliability.csv: fault configurations, over valid and drain-complete reps."""
    f = runs[runs["fault_name"].notna()]
    rows = []
    for (exp, cid), g in f.groupby(["experiment", "config_id"], sort=True):
        ok = g[g["valid"].fillna(False).astype(bool) & (g["drain_status"] == "complete")]
        row = {"experiment": exp, "config_id": cid, "label": g["label"].iloc[0], "fault_name": g["fault_name"].iloc[0],
               "queue_type": g["queue_type"].iloc[0], "topology": g["topology"].iloc[0],
               "persistent": g["persistent"].iloc[0], "confirms": g["confirms"].iloc[0],
               "n_reps": int(len(g)), "n_used": int(len(ok))}
        for m in RELIABILITY_METRICS:
            row[f"{m}_median"], row[f"{m}_min"], row[f"{m}_max"] = _agg(ok[m])
        rows.append(row)
    return pd.DataFrame(rows)


def recovery_table(runs: pd.DataFrame) -> pd.DataFrame:
    """recovery.csv: fault configurations, median/min/max of recovery times plus censoring counts."""
    f = runs[runs["fault_name"].notna()]
    rows = []
    for (exp, cid), g in f.groupby(["experiment", "config_id"], sort=True):
        ok = g[g["valid"].fillna(False).astype(bool)]
        row = {"experiment": exp, "config_id": cid, "label": g["label"].iloc[0], "fault_name": g["fault_name"].iloc[0],
               "queue_type": g["queue_type"].iloc[0], "topology": g["topology"].iloc[0],
               "n_reps": int(len(g)), "n_valid": int(len(ok))}
        for m in RECOVERY_METRICS:
            row[f"{m}_median"], row[f"{m}_min"], row[f"{m}_max"] = _agg(ok[m])
        for m in RECOVERY_COUNTS:
            row[f"n_{m}"] = int(ok[m].fillna(False).astype(bool).sum())
        rows.append(row)
    return pd.DataFrame(rows)


def perftest_table(runs: pd.DataFrame) -> pd.DataFrame:
    """perftest.csv: one row per PerfTest configuration."""
    f = runs[(runs["tool"] == "perftest") & runs["valid"].fillna(False).astype(bool)]
    rows = []
    for (exp, cid), g in f.groupby(["experiment", "config_id"], sort=True):
        rate = _agg(g["recv_rate_mean"])
        rows.append({
            "experiment": exp, "config_id": cid, "queue_type": g["queue_type"].iloc[0],
            "persistent": g["persistent"].iloc[0], "size_bytes": g["size_bytes"].iloc[0],
            "topology": g["topology"].iloc[0], "recv_rate_median": rate[0], "recv_rate_min": rate[1],
            "recv_rate_max": rate[2], "mb_s_median": _agg(g["consumed_mb_s"])[0],
            "lat_median_us_median": _agg(g["perftest_lat_median_us"])[0], "n_reps": int(len(g)),
            "mb_s_min": _agg(g["consumed_mb_s"])[1], "mb_s_max": _agg(g["consumed_mb_s"])[2],
        })
    return pd.DataFrame(rows)


def build_manifest(runs: pd.DataFrame) -> dict[str, Any]:
    """analysis_manifest.json: counts, invalid/failed/drain-incomplete runs, git and VM consistency."""
    exps: dict[str, Any] = {}
    for exp, g in runs.groupby("experiment", dropna=False, sort=True):
        commits = sorted({str(c) for c in g["git_commit"].dropna()})
        vms = sorted({f"{a}cpu/{b}B" for a, b in zip(g["docker_vm_ncpu"], g["docker_vm_mem_bytes"])
                      if not pd.isna(a)})
        exps[str(exp)] = {
            "runs": int(len(g)),
            "ok": int((g["status"] == "ok").sum()),
            "valid": int(g["valid"].fillna(False).astype(bool).sum()),
            "git_commits": commits,
            "git_commit_mixture": len(commits) > 1,
            "docker_vm": vms,
            "docker_vm_drift": len(vms) > 1,
            "unknown_git_commit": int(g["git_commit"].isna().sum()),
        }

    def listing(mask: pd.Series, reason_col: str) -> list[dict[str, Any]]:
        return [{"run_id": r["run_id"], "run_dir": r["run_dir"], "status": r["status"],
                 "reason": r[reason_col] if not pd.isna(r[reason_col]) else None}
                for _, r in runs[mask].iterrows()]

    valid = runs["valid"].fillna(False).astype(bool)
    return {
        "generated_utc": _dt.datetime.now(_dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": os.getenv("RMQ_GIT_COMMIT") or None,
        "n_runs": int(len(runs)),
        "experiments": exps,
        "invalid_runs": listing((runs["status"] == "ok") & ~valid, "flags"),
        "failed_runs": listing(runs["status"] != "ok", "error"),
        "drain_incomplete_runs": listing(runs["drain_status"] == "timeout", "flags"),
        "flagged_runs": listing(runs["flags"].fillna("").astype(str) != "", "flags"),
    }


def analyze(raw_root: Path | str = "results/raw", out_dir: Path | str = "results/processed") -> dict[str, Any]:
    """`rmqbench analyze` (§6.2): raw -> processed tables. Idempotent; never writes under raw_root."""
    from rmqbench.metrics.throughput import peak_sustainable

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    collector = SeriesCollector()
    runs = build_runs_table(raw_root, collector)
    configs = aggregate_configs(runs)
    steady = configs[configs["fault_name"].isna() & (configs["tool"] == "harness")] if not configs.empty else configs
    if not steady.empty and "sustainable_config" in steady:
        steady = steady[steady["sustainable_config"].notna()]
    peaks = peak_sustainable(steady)
    tables = {
        "runs.csv": runs,
        "configs.csv": configs,
        "peak_sustainable.csv": peaks,
        "reliability.csv": reliability_table(runs),
        "recovery.csv": recovery_table(runs),
        "perftest.csv": perftest_table(runs),
        "timeseries.csv": collector.timeseries(),
        "latency_cdf.csv": collector.cdf(),
    }
    for name, df in tables.items():
        df.to_csv(out / name, index=False)
    manifest = build_manifest(runs)
    manifest["tables"] = {k: int(len(v)) for k, v in tables.items()}
    (out / "analysis_manifest.json").write_text(json.dumps(manifest, indent=2, default=_json_default), encoding="utf-8")
    return manifest


def _json_default(o: Any) -> Any:
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    return str(o)


# ----------------------------------------------------------------------------- per-second series & pooled CDFs

TS_COLUMNS = ["run_id", "experiment", "config_id", "label", "rep", "queue_type", "topology", "valid", "second",
              "t_rel_fault_s", "t_rel_burst_s", "offered", "published", "consumed", "consumed_all", "depth", "p99_ms",
              "n_lat"]
CDF_EXPERIMENT_PREFIXES = ("e2_",)


def needs_timeseries(cfg: dict[str, Any]) -> bool:
    """Burst / overload / fault runs: their figures are time series (§6.4)."""
    wl = cfg.get("workload") or {}
    return bool(cfg.get("fault")) or wl.get("pattern") in ("burst", "ramp") or float(wl.get("processing_ms") or 0) > 0


def run_timeseries(run: RunData) -> pd.DataFrame:
    """Per 1-s bin: offered/published/consumed/consumed_all, median depth, nearest-rank p99 of the
    end-to-end latency of first deliveries received in the bin (null when n < 100)."""
    from rmqbench.metrics.latency import percentile_nearest_rank
    from rmqbench.metrics.load import NS, first_deliveries, queue_depth, run_times
    from rmqbench.metrics.throughput import bin_rates

    t = run_times(run)
    b = bin_rates(run).reset_index()
    d = queue_depth(run)
    if not d.empty:
        d = d.assign(second=(d["t_ns"] - t.t0) // NS)
        b = b.merge(d.groupby("second")["depth"].median().reset_index(), on="second", how="left")
    else:
        b["depth"] = np.nan
    fd = first_deliveries(run.deliv)
    if not fd.empty:
        lat = pd.DataFrame({"second": (fd["t_recv_ns"].to_numpy(np.int64) - t.t0) // NS,
                            "lat": (fd["t_recv_ns"].to_numpy(np.int64) - fd["t_send_ns"].to_numpy(np.int64)) / 1e6})
        g = lat.groupby("second")["lat"]
        p99 = g.apply(lambda v: percentile_nearest_rank(v.to_numpy(), 99)).rename("p99_ms")
        b = b.merge(p99.reset_index(), on="second", how="left").merge(g.size().rename("n_lat").reset_index(),
                                                                       on="second", how="left")
    else:
        b["p99_ms"], b["n_lat"] = np.nan, 0
    b["t_rel_fault_s"] = b["second"] - t.rel(t.t_f) if t.t_f is not None else np.nan
    wl = config_of(run).get("workload") or {}
    burst = wl.get("burst") or {}
    if wl.get("pattern") == "burst" and burst:
        b["t_rel_burst_s"] = b["second"] - (t.warmup_s + float(burst.get("at_s", 0)))
    else:
        b["t_rel_burst_s"] = np.nan
    return b


class SeriesCollector:
    """Gathers per-second series and pooled latency samples while `analyze` walks the runs."""

    def __init__(self) -> None:
        self._ts: list[pd.DataFrame] = []
        self._samples: dict[tuple[str, str], list[np.ndarray]] = {}
        self._meta: dict[tuple[str, str], dict[str, Any]] = {}

    def add(self, run: RunData, row: dict[str, Any], rec: dict[str, Any] | None) -> None:
        from rmqbench.metrics.latency import window_latencies

        cfg = config_of(run)
        valid = bool(row.get("valid"))
        if needs_timeseries(cfg):
            ts = run_timeseries(run)
            for k in ("run_id", "experiment", "config_id", "label", "rep", "queue_type", "topology"):
                ts[k] = row.get(k)
            ts["valid"] = valid
            self._ts.append(ts.reindex(columns=TS_COLUMNS))
        exp = str(row.get("experiment") or "")
        if valid and exp.startswith(CDF_EXPERIMENT_PREFIXES) and rec is None:
            key = (exp, str(row.get("config_id")))
            self._samples.setdefault(key, []).append(window_latencies(run)["lat_e2e_ms"].to_numpy(np.float64))
            self._meta[key] = {k: row.get(k) for k in ("label", "queue_type", "topology", "series_label",
                                                        "rate_total_target")}

    def timeseries(self) -> pd.DataFrame:
        return pd.concat(self._ts, ignore_index=True) if self._ts else pd.DataFrame(columns=TS_COLUMNS)

    def cdf(self) -> pd.DataFrame:
        """Pooled raw samples of all valid reps of a configuration at the §5.2 percentile list."""
        from rmqbench.metrics.latency import CDF_PERCENTILES, percentile_nearest_rank

        rows = []
        for (exp, cid), parts in sorted(self._samples.items()):
            pooled = np.concatenate(parts) if parts else np.array([])
            for p in CDF_PERCENTILES:
                if pooled.size == 0:
                    break
                v = float(pooled.min()) if p == 0 else percentile_nearest_rank(pooled, p)
                if v is not None:
                    rows.append({"experiment": exp, "config_id": cid, **self._meta[(exp, cid)],
                                 "n_reps": len(parts), "n": int(pooled.size), "percentile": float(p),
                                 "latency_ms": v})
        return pd.DataFrame(rows)
