"""meta.json builder (§4.6): run identity, resolved config, timing, software, images, host, broker.

Every value comes from a real source (environment, Docker API, management API, files).
A value that cannot be determined is stored as ``null`` -- never a placeholder.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import sys
from typing import Any

import httpx

from rmqbench import __version__
from rmqbench.spec import RunConfig

REPO_ROOT = Path(os.getenv("RMQ_REPO_ROOT", "/app"))
LIBS = ["aio-pika", "pandas", "numpy", "pyarrow", "pydantic", "typer", "httpx", "docker", "matplotlib", "rich", "PyYAML"]
CONF_FILES = ["90-bench-base.conf", "91-bench-cluster.conf", "advanced.config"]


def _git_info() -> tuple[str | None, bool | None]:
    """Commit and dirty flag, passed in by the Makefile (the container has no git)."""
    commit = os.getenv("RMQ_GIT_COMMIT") or None
    dirty_env = os.getenv("RMQ_GIT_DIRTY")
    dirty = None if dirty_env is None or dirty_env == "" else dirty_env not in ("0", "false", "False")
    return commit, dirty


def _lib_versions() -> dict[str, str | None]:
    out: dict[str, str | None] = {}
    for name in LIBS:
        try:
            out[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            out[name] = None
    return out


def _sha256_file(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _mgmt_get(path: str, nodes: list[str]) -> Any:
    for node in nodes:
        try:
            r = httpx.get(f"http://{node}:15672/api{path}", auth=("bench", "bench"), timeout=3.0)
            if r.status_code == 200:
                return r.json()
        except Exception:
            continue
    return None


def _image_ref(docker_client: Any, tag: str | None) -> dict[str, Any] | None:
    if not tag:
        return None
    digest = None
    if docker_client is not None:
        try:
            img = docker_client.images.get(tag)
            rd = img.attrs.get("RepoDigests") or []
            digest = rd[0].split("@")[-1] if rd else img.id
        except Exception:
            digest = None
    return {"tag": tag, "digest": digest}


def _uptime_s() -> float | None:
    try:
        return float(Path("/proc/uptime").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def collect_meta(
    cfg: RunConfig,
    env: Any = None,
    benv: Any = None,
    run_id: str = "",
    rep: int = 1,
    order: int = 0,
    spec_path: str = "",
    spec_sha256: str = "",
    plan_seed: int | None = None,
    experiment: str | None = None,
    docker_client: Any = None,
) -> dict[str, Any]:
    """Build the run's meta.json dictionary (written at start, completed by ``finalize_meta``)."""
    nodes = list(getattr(benv, "nodes", None) or ["rabbit1"])
    client = docker_client if docker_client is not None else getattr(benv, "client", None)
    git_commit, git_dirty = _git_info()

    overview = _mgmt_get("/overview", nodes) or {}
    node_info = _mgmt_get("/nodes", nodes) or []
    plugins = None
    if node_info:
        plugins = sorted(node_info[0].get("enabled_plugins") or [])
    ff = _mgmt_get("/feature-flags", nodes)
    feature_flags = {f.get("name"): f.get("state") for f in ff} if isinstance(ff, list) else None

    docker_server = None
    docker_vm: dict[str, Any] = {"ncpu": None, "mem_bytes": None, "kernel": None}
    if client is not None:
        try:
            info = client.info()
            docker_server = info.get("ServerVersion")
            docker_vm = {"ncpu": info.get("NCPU"), "mem_bytes": info.get("MemTotal"), "kernel": info.get("KernelVersion")}
        except Exception:
            pass

    host_file = _read_json(REPO_ROOT / "results" / "host_info.json") or {}
    calib_path = REPO_ROOT / "results" / "calibration.json"
    calib = _read_json(calib_path)

    queue_args: dict[str, Any] = {"x-queue-type": cfg.queue.type}
    if cfg.queue.type == "quorum":
        queue_args["x-delivery-limit"] = cfg.queue.delivery_limit

    meta: dict[str, Any] = {
        "schema_version": 1,
        "run_id": run_id or f"{cfg.config_id}__r{rep:02d}",
        "experiment": experiment,
        "config_id": cfg.config_id,
        "label": cfg.label,
        "rep": rep,
        "order_in_plan": order,
        "plan_seed": plan_seed,
        "spec_path": spec_path,
        "spec_sha256": spec_sha256,
        "topology": cfg.topology,
        "tool": cfg.tool,
        "config": cfg.model_dump(mode="json"),
        "status": "pending",
        "flags": [],
        "drain_status": "n/a",
        "timing": {
            "wall_start_utc": _dt.datetime.now(_dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "t_start_ns": None,
            "t_fault_ns": None,
            "marks_ns": {},
            "reset_s": {},
        },
        "software": {
            "git_commit": git_commit,
            "git_dirty": git_dirty,
            "rmqbench_version": __version__,
            "python": sys.version.split()[0],
            "libs": _lib_versions(),
            "docker_server_version": docker_server,
            "docker_compose_version": os.getenv("RMQ_COMPOSE_VERSION") or None,
            "rabbitmq_version": overview.get("rabbitmq_version"),
            "erlang_version": overview.get("erlang_version"),
        },
        "images": {
            "rabbitmq": _image_ref(client, os.getenv("RABBITMQ_IMAGE")),
            "bench": _image_ref(client, "rmqeval-bench:local"),
        },
        "host": {
            "model": host_file.get("model"),
            "chip": host_file.get("chip"),
            "ncpu": host_file.get("ncpu"),
            "mem_bytes": host_file.get("mem_bytes"),
            "macos": host_file.get("macos"),
            "on_ac_power": host_file.get("on_ac_power"),
            "host_info_captured_utc": host_file.get("captured_utc"),
            "docker_vm": docker_vm,
        },
        "resources": {
            "preset": os.getenv("RMQ_PRESET") or None,
            "broker_cpus": getattr(env, "broker_cpus", None),
            "broker_mem": getattr(env, "broker_mem", None),
            "bench_cpus": getattr(env, "bench_cpus", None),
            "bench_mem": os.getenv("BENCH_MEM") or None,
            "rate_scale": getattr(env, "rate_scale", None),
        },
        "broker": {
            "topology": cfg.topology,
            "nodes": nodes,
            "plugins": plugins,
            "feature_flags": feature_flags,
            "conf_sha256": {f: _sha256_file(REPO_ROOT / "docker" / "rabbitmq" / f) for f in CONF_FILES},
            "queue_args": queue_args,
            "queue_info": {},
        },
        "clock": {"source": "time.monotonic_ns", "uptime_s_at_start": _uptime_s()},
        "calibration": {
            "max_clean_rate_per_producer": calib.get("max_clean_rate_per_producer") if calib else None,
            "file_sha256": _sha256_file(calib_path) if calib else None,
        },
        "workers": {
            "producers": cfg.workload.producers,
            "consumers": cfg.workload.consumers,
            "counters": {},
        },
    }
    if cfg.tool == "perftest":
        meta["software"]["perftest_version"] = (os.getenv("PERFTEST_IMAGE") or ":").split(":")[-1] or None
        meta["images"]["perftest"] = _image_ref(client, os.getenv("PERFTEST_IMAGE"))
    return meta


def finalize_meta(
    meta: dict[str, Any],
    *,
    status: str = "ok",
    flags: list[str] | None = None,
    drain_status: str = "complete",
    t_start_ns: int | None = None,
    t_fault_ns: int | None = None,
    marks_ns: dict[str, int] | None = None,
    reset_s: dict[str, float] | None = None,
    queue_info: dict[str, Any] | None = None,
    workers_counters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Complete the metadata at the end of the run."""
    meta["status"] = status
    meta["flags"] = list(flags or [])
    meta["drain_status"] = drain_status
    timing = meta["timing"]
    if t_start_ns is not None:
        timing["t_start_ns"] = t_start_ns
    if t_fault_ns is not None:
        timing["t_fault_ns"] = t_fault_ns
    if marks_ns:
        timing["marks_ns"].update(marks_ns)
    if reset_s:
        timing["reset_s"].update(reset_s)
    if queue_info:
        meta["broker"]["queue_info"].update(queue_info)
    if workers_counters:
        meta["workers"]["counters"] = workers_counters
    return meta


def build_meta(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Backward compatibility wrapper."""
    if args and isinstance(args[0], RunConfig):
        return collect_meta(args[0], **kwargs)
    return {}
