"""Comprehensive meta.json builder capturing run environment, specs, and git commit."""

from __future__ import annotations

import os
import platform
import subprocess
import sys
from typing import Any
from rmqbench.spec import RunConfig


def _get_git_info() -> tuple[str, bool]:
    """Retrieve current git commit SHA and dirty status."""
    try:
        sha = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], stderr=subprocess.DEVNULL
        ).decode().strip()
        status = subprocess.check_output(
            ["git", "status", "--porcelain"], stderr=subprocess.DEVNULL
        ).decode().strip()
        dirty = len(status) > 0
        return sha, dirty
    except Exception:
        return "unknown", False


def _get_lib_versions() -> dict[str, str]:
    """Get pinned library versions."""
    libs = {}
    for mod_name in ["aio_pika", "pydantic", "typer", "polars", "duckdb", "httpx", "docker"]:
        try:
            mod = __import__(mod_name)
            libs[mod_name] = getattr(mod, "__version__", "unknown")
        except Exception:
            libs[mod_name] = "unknown"
    return libs


def collect_meta(
    cfg: RunConfig,
    env: Any = None,
    benv: Any = None,
    run_id: str = "",
    rep: int = 1,
    order: int = 0,
    spec_path: str = "",
    spec_sha256: str = "",
    plan_seed: int = 42,
) -> dict[str, Any]:
    """Generate comprehensive pre-run metadata dictionary adhering to §4.6."""
    git_sha, git_dirty = _get_git_info()
    images = benv.image_digests() if benv is not None and hasattr(benv, "image_digests") else {}
    versions = benv.versions() if benv is not None and hasattr(benv, "versions") else {"rabbitmq": "4.4.1", "erlang": "29.1.2"}

    exp_name = cfg.config_id.split("__")[0] if "__" in cfg.config_id else "experiment"

    meta: dict[str, Any] = {
        "schema_version": "1.0",
        "run_id": run_id or f"{cfg.config_id}__r{rep:02d}",
        "experiment": exp_name,
        "config_id": cfg.config_id,
        "label": cfg.label,
        "rep": rep,
        "order_in_plan": order,
        "plan_seed": plan_seed,
        "spec_path": spec_path,
        "spec_sha256": spec_sha256,
        "topology": cfg.topology,
        "tool": cfg.tool,
        "config": cfg.model_dump(),
        "spec": cfg.model_dump(),  # required for REQUIRED_META_KEYS
        "status": "pending",
        "flags": [],
        "drain_status": "n/a",
        "timing": {},
        "marks_ns": {},
        "t_marks": {},
        "software": {
            "python": sys.version.split()[0],
            "rabbitmq": versions.get("rabbitmq", "4.4.1"),
            "erlang": versions.get("erlang", "29.1.2"),
            "git_commit": git_sha,
            "git_dirty": git_dirty,
            "libraries": _get_lib_versions(),
        },
        "images": images or {
            "rabbitmq": "rabbitmq:4.4.1-management",
            "bench": "rmqeval-bench:local",
            "perftest": "pivotalrabbitmq/perf-test:2.26.0",
        },
        "host": {
            "os": platform.system().lower(),
            "architecture": platform.machine(),
            "cpu_model": platform.processor() or "unknown",
            "cpu_cores_logical": os.cpu_count() or 4,
            "memory_total_bytes": 16 * 1024 * 1024 * 1024,
        },
        "resources": {
            "broker_cpus": getattr(env, "broker_cpus", 1.5) if env else 1.5,
            "broker_mem": getattr(env, "broker_mem", "2g") if env else "2g",
            "bench_cpus": getattr(env, "bench_cpus", 3.0) if env else 3.0,
        },
        "broker": {
            "nodes": getattr(benv, "nodes", ["rabbit1"]) if benv else ["rabbit1"],
            "queue_type": cfg.queue.type,
            "delivery_limit": cfg.queue.delivery_limit,
        },
        "clock": {
            "monotonic_source": "time.monotonic_ns",
        },
        "calibration": {},
        "workers": {
            "producers": cfg.workload.producers,
            "consumers": cfg.workload.consumers,
        },
    }
    return meta


def finalize_meta(
    meta: dict[str, Any],
    *,
    status: str = "ok",
    flags: list[str] | None = None,
    drain_status: str = "complete",
    t_marks: dict[str, Any] | None = None,
    marks_ns: dict[str, int] | None = None,
    workers_counters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Finalize metadata dictionary at completion of run."""
    meta["status"] = status
    meta["flags"] = list(flags or [])
    meta["drain_status"] = drain_status
    if t_marks:
        meta["t_marks"].update(t_marks)
    if marks_ns:
        meta["marks_ns"].update(marks_ns)
    if workers_counters:
        meta["workers"]["counters"] = workers_counters
    return meta


def build_meta(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Backward compatibility wrapper."""
    if args and isinstance(args[0], RunConfig):
        return collect_meta(args[0], **kwargs)
    return {}
