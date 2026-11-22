"""Batch execution runner across planned runs."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Any, Sequence
from rmqbench.plan import build_plan, pending_items
from rmqbench.spec import load_spec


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
    reps: int = 1,
    results_dir: Path | str = "results/raw",
    retry_failed: bool = False,
    note: str = "",
) -> BatchSummary:
    """Execute a batch of experiment specifications."""
    summary = BatchSummary()
    base_dir = Path(results_dir)
    for s in specs:
        spec = load_spec(s)
        plan = build_plan(spec, reps=reps)
        summary.total += len(plan)
        pending = pending_items(plan, base_dir)
        summary.skipped += (len(plan) - len(pending))
        for item in plan:
            run_dir = base_dir / item.experiment / item.config.config_id / f"rep{item.rep}"
            alt_dir = base_dir / item.run_id
            target = run_dir if run_dir.exists() else alt_dir
            comp = target / "run_complete.json"
            if comp.exists():
                try:
                    data = json.loads(comp.read_text(encoding="utf-8"))
                    if data.get("status") == "ok":
                        summary.completed += 1
                    else:
                        summary.failed += 1
                except Exception:
                    summary.failed += 1
    return summary


class BatchRunner:
    """Batch executor for planned experiment configurations."""

    pass
