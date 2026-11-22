"""Client-bottleneck calibration (§7.5): `rmqbench calibrate` -> results/calibration.json."""

from __future__ import annotations

import datetime as _dt
import json
import os
from pathlib import Path
from typing import Any

from rmqbench.metrics.flags import bench_cpu_saturated, client_limited, run_flags
from rmqbench.metrics.load import config_of, load_run
from rmqbench.metrics.throughput import steady_throughput

SPEC = Path("experiments/calibrate_single.yaml")
LIMIT_FLAGS = {"client_limited", "bench_cpu_saturated"}


def summarize_calibration(raw_exp_dir: Path) -> dict[str, Any]:
    """Per rate step (per producer): reps, flags and throughput; max_clean_rate_per_producer.

    A step is clean when every rep finished with status ok and none has client_limited or
    bench_cpu_saturated. ``max_clean_rate_per_producer`` is the highest step such that it and
    every lower step are clean (DEV-008: the literal "highest clean step" could skip over a
    limited step).
    """
    steps: dict[float, dict[str, Any]] = {}
    for rc in sorted(raw_exp_dir.glob("*/rep*/run_complete.json")):
        run_dir = rc.parent
        if ".failed-" in run_dir.name:
            continue
        status = json.loads(rc.read_text())["status"]
        meta = json.loads((run_dir / "meta.json").read_text()) if (run_dir / "meta.json").exists() else {}
        wl = (meta.get("config") or {}).get("workload") or {}
        if not wl:
            continue
        rate = float(wl["rate_total"]) / int(wl.get("producers", 1))
        st = steps.setdefault(rate, {"reps": 0, "ok": 0, "flagged": 0, "flags": [], "consumed_mean": [],
                                     "reasons": []})
        st["reps"] += 1
        if status != "ok":
            st["reasons"].append(f"{run_dir.name}: status {status}")
            continue
        run = load_run(run_dir)
        flags = run_flags(run)
        st["ok"] += 1
        st["flags"].append(sorted(flags))
        st["consumed_mean"].append(round(steady_throughput(run)["consumed_mean"], 1))
        hit = LIMIT_FLAGS & set(flags)
        if hit:
            st["flagged"] += 1
            cl = client_limited(run)[1]
            sat = bench_cpu_saturated(run)[1]
            st["reasons"].append(f"{run_dir.name}: {sorted(hit)} {cl or ''} bench_cpu_frac={sat}")
    for s in steps.values():
        s["clean"] = s["reps"] > 0 and s["ok"] == s["reps"] and s["flagged"] == 0
    max_clean = None
    for rate in sorted(steps):
        if not steps[rate]["clean"]:
            break
        max_clean = rate
    return {"max_clean_rate_per_producer": max_clean,
            "per_step": {str(int(k)) if float(k).is_integer() else str(k): v for k, v in sorted(steps.items())}}


def write_calibration(raw_root: Path = Path("results/raw"), out: Path = Path("results/calibration.json"),
                      bench_cpus: float | None = None) -> dict[str, Any]:
    res = summarize_calibration(raw_root / "calibrate_single")
    payload = {
        "max_clean_rate_per_producer": res["max_clean_rate_per_producer"],
        "per_step": res["per_step"],
        "bench_cpus": bench_cpus,
        "git_commit": os.getenv("RMQ_GIT_COMMIT") or None,
        "created_utc": _dt.datetime.now(_dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "spec": str(SPEC),
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def run_calibration(spec: Path = SPEC, raw_root: Path = Path("results/raw"),
                    out: Path = Path("results/calibration.json")) -> dict[str, Any]:
    """Run (or resume) the calibration batch, then write results/calibration.json."""
    from rmqbench.env import load_runtime_env
    from rmqbench.runner import run_batch

    env = load_runtime_env()
    summary = run_batch([spec], results_dir=raw_root)
    payload = write_calibration(raw_root, out, bench_cpus=env.bench_cpus)
    payload["batch"] = {"completed": summary.completed, "failed": summary.failed, "skipped": summary.skipped}
    return payload
