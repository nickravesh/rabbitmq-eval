"""PerfTest cross-check (§7.3): CC1 (classic) and CC2 (quorum) -> docs/evidence/crosscheck.md."""

from __future__ import annotations

import datetime as _dt
import json
from pathlib import Path
from typing import Any

import pandas as pd

HARNESS_EXP = "crosscheck_harness_single"
PERFTEST_EXP = "crosscheck_perftest_single"
CEILING_EXP = "crosscheck_ceiling_perftest_single"
RATE_TOL = 0.05
P50_REL_TOL = 0.30
P50_ABS_TOL_MS = 1.0


def _median(s: pd.Series) -> float | None:
    v = pd.to_numeric(s, errors="coerce").dropna()
    return float(v.median()) if not v.empty else None


def _range(s: pd.Series) -> str:
    v = pd.to_numeric(s, errors="coerce").dropna()
    if v.empty:
        return "n/a"
    fmt = "{:.1f}" if v.abs().max() >= 10 else "{:.3f}"
    return f"{fmt.format(v.min())}-{fmt.format(v.max())}"


def evaluate(runs: pd.DataFrame, calibration: dict[str, Any] | None) -> dict[str, Any]:
    ok = runs[runs["valid"].fillna(False).astype(bool)]
    cases = []
    for case, qt in (("CC1", "classic"), ("CC2", "quorum")):
        h = ok[(ok["experiment"] == HARNESS_EXP) & (ok["queue_type"] == qt)]
        p = ok[(ok["experiment"] == PERFTEST_EXP) & (ok["queue_type"] == qt)]
        h_rate, p_rate = _median(h["consumed_mean"]), _median(p["recv_rate_mean"])
        h_p50 = _median(h["p50_ms"])
        p_p50_us = _median(p["perftest_lat_median_us"])
        p_p50 = p_p50_us / 1000.0 if p_p50_us is not None else None
        rate_dev = abs(h_rate - p_rate) / p_rate if (h_rate is not None and p_rate) else None
        p50_tol = max(P50_ABS_TOL_MS, P50_REL_TOL * p_p50) if p_p50 is not None else None
        p50_dev = abs(h_p50 - p_p50) if (h_p50 is not None and p_p50 is not None) else None
        rate_pass = rate_dev is not None and rate_dev <= RATE_TOL
        p50_pass = p50_dev is not None and p50_dev <= p50_tol
        cases.append({
            "case": case, "queue_type": qt,
            "harness_reps_valid": int(len(h)), "perftest_reps_valid": int(len(p)),
            "harness_consumed_mean": h_rate, "harness_consumed_range": _range(h["consumed_mean"]),
            "perftest_recv_rate": p_rate, "perftest_recv_range": _range(p["recv_rate_mean"]),
            "rate_deviation": rate_dev, "rate_pass": rate_pass,
            "harness_p50_ms": h_p50, "harness_p50_range": _range(h["p50_ms"]),
            "perftest_p50_ms": p_p50, "p50_abs_diff_ms": p50_dev, "p50_tolerance_ms": p50_tol, "p50_pass": p50_pass,
            "harness_flags": sorted({f for fl in h["flags"].fillna("") for f in str(fl).split(";") if f}),
            "pass": bool(rate_pass and p50_pass and len(h) >= 1 and len(p) >= 1),
        })

    ceiling: dict[str, Any] = {"ratio": None}
    c = ok[ok["experiment"] == CEILING_EXP]
    pt_ceiling = _median(c["recv_rate_mean"])
    max_clean = (calibration or {}).get("max_clean_rate_per_producer")
    if max_clean is not None:
        step = (calibration or {}).get("per_step", {}).get(str(int(max_clean)), {})
        vals = step.get("consumed_mean") or []
        h_at_clean = float(pd.Series(vals).median()) if vals else None
        ceiling.update(max_clean_rate_per_producer=max_clean, harness_consumed_at_max_clean=h_at_clean,
                       perftest_unthrottled_recv_rate=pt_ceiling, perftest_reps_valid=int(len(c)))
        if h_at_clean is not None and pt_ceiling:
            ceiling["ratio"] = h_at_clean / pt_ceiling
    return {"cases": cases, "ceiling": ceiling, "pass": all(x["pass"] for x in cases)}


def _f(v: Any, fmt: str = "{:.1f}") -> str:
    return "n/a" if v is None else fmt.format(v)


def write_markdown(res: dict[str, Any], path: Path) -> None:
    lines = [
        "# PerfTest cross-check (§7.3)",
        "",
        f"Generated {_dt.datetime.now(_dt.UTC).strftime('%Y-%m-%d %H:%M UTC')} by `rmqbench crosscheck` "
        "from `results/processed/runs.csv`.",
        "",
        "Settings (both tools): single node, fresh broker per run, 1 producer / 1 consumer, 1 KB, persistent, "
        "publisher confirms with a 500-message window, prefetch 100, manual ack, 2000 msg/s offered, 60 s. "
        "PerfTest receive rate = mean of its per-second `received` values for seconds >= 15 (§5.1); PerfTest "
        "median latency = median of its per-second consumer-latency medians over the same seconds. Harness = "
        "`consumed_mean` and per-run `p50` over the 60-s window after a 15-s warm-up. Values are medians over "
        "valid repetitions (range in brackets).",
        "",
        "| Case | Queue | Harness consumed msg/s | PerfTest recv msg/s | Deviation | <= 5 % | Harness p50 ms | "
        "PerfTest p50 ms | abs diff ms | tolerance ms | p50 OK | Result |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for c in res["cases"]:
        lines.append(
            f"| {c['case']} | {c['queue_type']} | {_f(c['harness_consumed_mean'])} ({c['harness_consumed_range']}) | "
            f"{_f(c['perftest_recv_rate'])} ({c['perftest_recv_range']}) | {_f(c['rate_deviation'], '{:.2%}')} | "
            f"{'yes' if c['rate_pass'] else 'NO'} | {_f(c['harness_p50_ms'], '{:.3f}')} ({c['harness_p50_range']}) | "
            f"{_f(c['perftest_p50_ms'], '{:.3f}')} | {_f(c['p50_abs_diff_ms'], '{:.3f}')} | "
            f"{_f(c['p50_tolerance_ms'], '{:.3f}')} | {'yes' if c['p50_pass'] else 'NO'} | "
            f"**{'PASS' if c['pass'] else 'FAIL'}** |"
        )
    lines += ["", f"Valid reps: " + "; ".join(
        f"{c['case']} harness {c['harness_reps_valid']}, PerfTest {c['perftest_reps_valid']}" for c in res["cases"]),
        "Harness flags seen: " + "; ".join(f"{c['case']}: {c['harness_flags'] or 'none'}" for c in res["cases"]),
        "", f"**Blocking criteria: {'PASS' if res['pass'] else 'FAIL'}**", "",
        "## Harness ceiling ratio (informational)", ""]
    ce = res["ceiling"]
    if ce.get("ratio") is None:
        lines.append("Not computed (calibration or unthrottled PerfTest runs missing).")
    else:
        lines += [
            f"- calibrated `max_clean_rate_per_producer`: {ce['max_clean_rate_per_producer']:g} msg/s",
            f"- harness 1P/1C consumed at that rate (median, calibration runs): {_f(ce['harness_consumed_at_max_clean'])} msg/s",
            f"- PerfTest 1P/1C unthrottled `recv_rate` (classic, transient, median of {ce['perftest_reps_valid']} reps): "
            f"{_f(ce['perftest_unthrottled_recv_rate'])} msg/s",
            f"- **harness ceiling ratio = {ce['ratio']:.2f}**"
            + (" (< 0.5: the E2 slide must state that latency above the harness ceiling was not measured and "
               "that E1/PerfTest supplies saturation throughput)" if ce["ratio"] < 0.5 else ""),
        ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_crosscheck(processed: Path = Path("results/processed"), out: Path = Path("docs/evidence/crosscheck.md"),
                   calibration_path: Path = Path("results/calibration.json")) -> dict[str, Any]:
    runs = pd.read_csv(processed / "runs.csv")
    calib = json.loads(calibration_path.read_text()) if calibration_path.exists() else None
    res = evaluate(runs, calib)
    write_markdown(res, out)
    return res
