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
    order: int = 0


def build_plan(
    spec: Any,
    env: Any = None,
    reps: int | None = None,
    seed: int | None = None,
) -> list[RunItem]:
    """Build randomized complete block plan for an experiment specification or configs."""
    rate_scale = env.rate_scale if env is not None and hasattr(env, "rate_scale") else 1.0
    if isinstance(spec, list):
        configs = spec
        spec_name = configs[0].name if configs and hasattr(configs[0], "name") else "exp"
        base_seed = seed if seed is not None else 42
        n_reps = reps if reps is not None else 3
    else:
        configs = expand_grid(spec, rate_scale=rate_scale)
        spec_name = spec.name
        base_seed = seed if seed is not None else spec.seed
        n_reps = reps if reps is not None else spec.reps

    items: list[RunItem] = []
    order_idx = 1

    for rep in range(1, n_reps + 1):
        rng = random.Random(base_seed + rep)
        block = list(configs)
        rng.shuffle(block)
        for cfg in block:
            run_id = f"{spec_name}__{cfg.config_id}__r{rep:02d}"
            items.append(
                RunItem(
                    run_id=run_id,
                    experiment=spec_name,
                    config=cfg,
                    rep=rep,
                    order=order_idx,
                )
            )
            order_idx += 1

    return items


def write_plan(items: list[RunItem], path: Path | str) -> None:
    """Serialize plan items to JSON file."""
    data = [
        {
            "run_id": item.run_id,
            "experiment": item.experiment,
            "config_id": item.config.config_id,
            "rep": item.rep,
            "order": item.order,
        }
        for item in items
    ]
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def pending_items(plan: list[RunItem], results_dir: Path | str = "results/raw") -> list[RunItem]:
    """Filter plan items to include only those whose run_complete.json is absent."""
    pending: list[RunItem] = []
    base_dir = Path(results_dir)

    for item in plan:
        run_dir = base_dir / item.experiment / item.config.config_id / f"rep{item.rep}"
        alt_dir = base_dir / item.run_id
        if (run_dir / "run_complete.json").exists() or (alt_dir / "run_complete.json").exists():
            continue
        pending.append(item)

    return pending
