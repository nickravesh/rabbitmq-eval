"""Batch execution runner across planned experiment runs."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import logging
from pathlib import Path
import time
from typing import Any, Sequence

from rmqbench.env import RuntimeEnv, load_runtime_env
from rmqbench.orchestrator import RunOrchestrator
from rmqbench.plan import RunItem, build_plan, pending_items, write_plan
from rmqbench.spec import load_spec, validate_spec

logger = logging.getLogger(__name__)


@dataclass
class BatchSummary:
    """Summary of batch run execution."""

    total: int = 0
    completed: int = 0
    failed: int = 0
    skipped: int = 0
    results: list[dict[str, Any]] = field(default_factory=list)


def run_batch(
    specs: Sequence[Path | str],
    reps: int | None = None,
    results_dir: Path | str = "results/raw",
    retry_failed: bool = False,
    note: str = "",
    only: str | None = None,
    dry_run: bool = False,
    env: RuntimeEnv | None = None,
    docker_client: Any = None,
    cooldown_s: float | None = None,
) -> BatchSummary:
    """Execute a batch of experiment specifications with resumption and failure tracking."""
    # Enforce §7.7: --retry-failed requires non-empty --note
    if retry_failed and not note.strip():
        raise ValueError("Error: --retry-failed requires --note '<diagnosis>' per §7.7")

    base_dir = Path(results_dir)
    base_dir.mkdir(parents=True, exist_ok=True)
    runtime_env = env or load_runtime_env()

    summary = BatchSummary()

    for s in specs:
        spec_path = Path(s)
        spec = load_spec(spec_path)
        spec_bytes = spec_path.read_bytes() if spec_path.exists() else b""
        spec_sha256 = hashlib.sha256(spec_bytes).hexdigest()

        # Refuse invalid specs, including configs above the calibration cap (§7.5 step 3)
        errs = validate_spec(spec, runtime_env)
        if errs:
            raise ValueError(f"spec {spec_path} is invalid:\n  - " + "\n  - ".join(errs))

        # Build plan
        plan = build_plan(spec, env=runtime_env, reps=reps)

        for item in plan:
            setattr(item, "spec_path", str(spec_path))
            setattr(item, "spec_sha256", spec_sha256)
            setattr(item, "plan_seed", spec.seed)

        if only:
            plan = [it for it in plan if only in it.config.label]

        # Handle --retry-failed: rename failed run directories to <dir>.failed-<n> per §7.7
        if retry_failed:
            for item in plan:
                run_dir = base_dir / item.experiment / item.config.config_id / f"rep{item.rep}"
                alt_dir = base_dir / item.run_id
                target = run_dir if run_dir.exists() else (alt_dir if alt_dir.exists() else None)
                if target is not None:
                    comp = target / "run_complete.json"
                    if comp.exists():
                        try:
                            comp_data = json.loads(comp.read_text(encoding="utf-8"))
                            if comp_data.get("status") == "failed":
                                n = 1
                                while (target.parent / f"{target.name}.failed-{n}").exists():
                                    n += 1
                                renamed_dir = target.parent / f"{target.name}.failed-{n}"
                                target.rename(renamed_dir)
                                # Record note in retry_notes.jsonl
                                notes_file = base_dir / item.experiment / "retry_notes.jsonl"
                                notes_file.parent.mkdir(parents=True, exist_ok=True)
                                with notes_file.open("a", encoding="utf-8") as f:
                                    f.write(
                                        json.dumps({
                                            "run_id": item.run_id,
                                            "renamed_to": renamed_dir.name,
                                            "note": note,
                                            "t_ns": time.monotonic_ns(),
                                        })
                                        + "\n"
                                    )
                        except Exception:
                            pass

        # Write plan file
        exp_plan_file = base_dir / spec.name / "plan.json"
        write_plan(plan, exp_plan_file)

        # Filter pending items
        pending = pending_items(plan, base_dir)
        summary.total += len(plan)
        summary.skipped += len(plan) - len(pending)

        if dry_run:
            logger.info("Dry run: %d items in plan, %d pending", len(plan), len(pending))
            continue

        orchestrator = RunOrchestrator(
            env=runtime_env,
            docker_client=docker_client,
            results_dir=base_dir,
            cooldown_s=cooldown_s,
        )

        for item in pending:
            logger.info("Executing run [%02d/%02d]: %s", item.order, len(plan), item.run_id)
            res = orchestrator.run_one(item)
            if res.status == "ok":
                summary.completed += 1
            else:
                summary.failed += 1
                print(f"\033[91mRun {item.run_id} failed: {res.error}\033[0m")

            summary.results.append({
                "run_id": item.run_id,
                "status": res.status,
                "error": res.error,
            })

    return summary


class BatchRunner:
    """Batch executor for planned experiment configurations."""

    def __init__(self, env: RuntimeEnv | None = None, docker_client: Any = None) -> None:
        self.env = env
        self.docker_client = docker_client

    def run(
        self,
        specs: Sequence[Path | str],
        reps: int | None = None,
        results_dir: Path | str = "results/raw",
        retry_failed: bool = False,
        note: str = "",
        only: str | None = None,
        dry_run: bool = False,
    ) -> BatchSummary:
        return run_batch(
            specs=specs,
            reps=reps,
            results_dir=results_dir,
            retry_failed=retry_failed,
            note=note,
            only=only,
            dry_run=dry_run,
            env=self.env,
            docker_client=self.docker_client,
        )
