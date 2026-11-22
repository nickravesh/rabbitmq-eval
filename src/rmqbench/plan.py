"""Randomized block experiment planner and batch resuming."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import random
from typing import Any
from rmqbench.spec import ExperimentSpec, RunConfig, expand_grid


@dataclass
class RunItem:
    """Single planned benchmark run item."""

    run_id: str
    experiment: str
    config: RunConfig
    rep: int


def build_plan(
    spec: ExperimentSpec,
    env: Any = None,
    reps: int = 3,
) -> list[RunItem]:
    """Build randomized complete block plan for an experiment specification."""
    configs = expand_grid(spec)
    items: list[RunItem] = []

    for rep in range(1, reps + 1):
        rng = random.Random(spec.seed + rep)
        block = list(configs)
        rng.shuffle(block)
        for cfg in block:
            run_id = f"{spec.name}__{cfg.config_id}__r{rep:02d}"
            items.append(
                RunItem(
                    run_id=run_id,
                    experiment=spec.name,
                    config=cfg,
                    rep=rep,
                )
            )

    return items


def write_plan(items: list[RunItem], path: Path) -> None:
    """Serialize plan items to JSON file."""
    data = [
        {
            "run_id": item.run_id,
            "experiment": item.experiment,
            "config_id": item.config.config_id,
            "rep": item.rep,
        }
        for item in items
    ]
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def pending_items(plan: list[RunItem], results_dir: Path) -> list[RunItem]:
    """Filter plan items to include only those whose run_complete.json is absent."""
    pending: list[RunItem] = []
    base_dir = Path(results_dir)

    for item in plan:
        run_dir = base_dir / item.experiment / item.config.config_id / f"rep{item.rep}"
        complete_file = run_dir / "run_complete.json"
        if not complete_file.exists():
            pending.append(item)

    return pending
