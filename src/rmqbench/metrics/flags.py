"""Run flags and validity (§5.6)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from rmqbench.metrics.load import NS, config_of, queue_depth, run_times, truthy

if TYPE_CHECKING:
    from rmqbench.metrics.load import RunData

# Flags that make a run invalid (excluded from all aggregates).
INVALIDATING = {"unexpected_messages", "returned_messages", "env_mismatch"}

CPU_LIMIT_PCT = 85.0
LOOP_LAG_P95_MS = 20.0
PACER_LAG_MS = 50.0
PACER_LAG_BIN_FRACTION = 0.10
BENCH_CPU_FRACTION = 0.9
BENCH_BIN_FRACTION = 0.20
SAMPLER_GAP_S = 5
REDELIVERY_RISK_COUNT = 15


def is_valid(flags: list[str], status: str = "ok") -> bool:
    """Invalid if status != ok or any of unexpected_messages, returned_messages, env_mismatch."""
    return status == "ok" and not any(f in INVALIDATING for f in flags)


def flag_window(run: RunData) -> tuple[int, int]:
    """Steady runs: W. Fault runs: the whole production period [t0, t_stop)."""
    t = run_times(run)
    if t.t_f is None:
        return t.w_start, t.w_end
    return t.t0, t.t_stop


def client_limited(run: RunData) -> tuple[bool, dict[str, Any]]:
    """§5.6 client_limited, evaluated per worker; any worker triggers it."""
    lo, hi = flag_window(run)
    w = run.workers
    if w.empty:
        return False, {}
    w = w[(w["t_ns"] >= lo) & (w["t_ns"] < hi)]
    max_inflight = float((config_of(run).get("workload") or {}).get("max_inflight", 2000))
    reasons: dict[str, Any] = {}
    for (role, wid), g in w.groupby(["role", "worker_id"]):
        name = f"{role}{wid}"
        cpu = pd.to_numeric(g["cpu_pct"], errors="coerce").dropna()
        if len(cpu) and cpu.mean() >= CPU_LIMIT_PCT:
            reasons[name] = f"mean cpu_pct {cpu.mean():.1f} >= {CPU_LIMIT_PCT}"
            continue
        lag = pd.to_numeric(g["loop_lag_ms_p99"], errors="coerce").dropna().to_numpy()
        if lag.size:
            from rmqbench.metrics.latency import percentile_nearest_rank

            p95 = percentile_nearest_rank(lag, 95)
            if p95 is not None and p95 >= LOOP_LAG_P95_MS:
                reasons[name] = f"p95 loop_lag_ms_p99 {p95:.1f} >= {LOOP_LAG_P95_MS}"
                continue
        pacer = pd.to_numeric(g["pacer_lag_ms_max"], errors="coerce")
        inflight = pd.to_numeric(g["inflight"], errors="coerce")
        valid = pacer.notna()
        n = int(valid.sum())
        if n:
            lagging = valid & (pacer >= PACER_LAG_MS)
            k = int(lagging.sum())
            if k / n > PACER_LAG_BIN_FRACTION:
                below_cap = int((inflight[lagging] < 0.9 * max_inflight).sum())
                if below_cap >= k / 2:
                    reasons[name] = f"pacer lag >= {PACER_LAG_MS} ms in {k}/{n} bins, {below_cap} below in-flight cap"
    return bool(reasons), reasons


def bench_cpu_saturated(run: RunData) -> tuple[bool, float | None]:
    """bench container cpu_pct >= 0.9 x BENCH_CPUS x 100 in more than 20 % of the window's bins."""
    bench_cpus = (run.meta.get("resources") or {}).get("bench_cpus")
    c = run.container
    if bench_cpus is None or c.empty:
        return False, None
    lo, hi = flag_window(run)
    b = c[(c["container"] == "bench") & (c["t_ns"] >= lo) & (c["t_ns"] < hi)].copy()
    b["cpu_pct"] = pd.to_numeric(b["cpu_pct"], errors="coerce")
    b = b.dropna(subset=["cpu_pct"])
    if b.empty:
        return False, None
    b["bin"] = (b["t_ns"] - lo) // NS
    per_bin = b.groupby("bin")["cpu_pct"].max()
    frac = float((per_bin >= BENCH_CPU_FRACTION * float(bench_cpus) * 100.0).mean())
    return frac > BENCH_BIN_FRACTION, frac


def sampler_gaps(run: RunData) -> bool:
    """More than 5 consecutive seconds without an ok queue sample in [t0, t_stop),
    not counting time inside [t_f, t_f + post_fault_s]."""
    t = run_times(run)
    d = queue_depth(run)
    times = d["t_ns"].to_numpy(np.int64) if not d.empty else np.array([], dtype=np.int64)
    pts = np.concatenate([[t.t0], np.sort(times[(times > t.t0) & (times < t.t_stop)]), [t.t_stop]])
    ex_lo = ex_hi = None
    if t.t_f is not None:
        ex_lo = t.t_f
        ex_hi = t.t_f + int(round(float(t.post_fault_s or 0) * NS))
    for a, b in zip(pts[:-1], pts[1:]):
        length = int(b - a)
        if ex_lo is not None:
            length -= max(0, min(b, ex_hi) - max(a, ex_lo))
        if length > SAMPLER_GAP_S * NS:
            return True
    return False


def run_flags(run: RunData, acc: dict[str, Any] | None = None) -> list[str]:
    """All data-derived flags of §5.6 (orchestrator flags such as worker_hung are merged elsewhere)."""
    from rmqbench.metrics.reliability import account

    if acc is None:
        acc = account(run)
    cfg = config_of(run)
    wl = cfg.get("workload") or {}
    flags: list[str] = []

    if config_of(run).get("tool", "harness") == "harness":
        if client_limited(run)[0]:
            flags.append("client_limited")
        if bench_cpu_saturated(run)[0]:
            flags.append("bench_cpu_saturated")
    if run.meta.get("drain_status") == "timeout":
        flags.append("drain_incomplete")
    bench_cpus = (run.meta.get("resources") or {}).get("bench_cpus")
    if bench_cpus is not None and int(wl.get("producers", 0)) + int(wl.get("consumers", 0)) + 1 > float(bench_cpus):
        flags.append("cpu_oversubscribed")
    if acc["unexpected"] > 0:
        flags.append("unexpected_messages")
    if acc["returned"] > 0:
        flags.append("returned_messages")
    if run.meta.get("status") == "env_mismatch" or "env_mismatch" in (run.meta.get("flags") or []):
        flags.append("env_mismatch")
    if cfg.get("tool", "harness") == "harness" and sampler_gaps(run):
        flags.append("sampler_gaps")
    if above_calibration_cap(run):
        flags.append("above_calibration_cap")
    if (cfg.get("queue") or {}).get("type") == "quorum" and acc.get("max_count", 0) >= REDELIVERY_RISK_COUNT:
        flags.append("redelivery_limit_risk")
    return flags


def node_alarm_seen(run: RunData, column: str = "disk_free_alarm") -> bool:
    """True if any ok node sample reports the alarm (used by E3/F7 checks)."""
    n = run.node
    if n.empty or column not in n:
        return False
    return bool(truthy(n[column]).any())


def above_calibration_cap(run: RunData) -> bool:
    """Run allowed above the §7.5 cap via allow_client_limited: flagged and drawn hollow."""
    cfg = config_of(run)
    wl = cfg.get("workload") or {}
    m = (run.meta.get("calibration") or {}).get("max_clean_rate_per_producer")
    if cfg.get("tool", "harness") != "harness" or not m or not wl.get("allow_client_limited"):
        return False
    from rmqbench.spec import RunConfig, cap_total, peak_profile_rate

    rc = RunConfig.model_validate(cfg)
    return peak_profile_rate(rc) > (cap_total(rc, {"max_clean_rate_per_producer": m}) or float("inf"))
