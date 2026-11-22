"""Cartesian product grid expansion, variant block merging, and exclusion filtering."""

from __future__ import annotations

import copy
import hashlib
import itertools
from typing import Any
from pydantic import BaseModel


def _deep_merge(target: dict[str, Any], source: dict[str, Any]) -> None:
    """Recursively merge source dictionary into target dictionary."""
    for k, v in source.items():
        if isinstance(v, dict) and isinstance(target.get(k), dict):
            _deep_merge(target[k], v)
        else:
            target[k] = copy.deepcopy(v)


def _get_nested_val(cfg_dict: dict[str, Any], key_path: str) -> Any:
    """Retrieve dot-separated path from nested dictionary."""
    parts = key_path.split(".")
    curr: Any = cfg_dict
    for p in parts:
        if isinstance(curr, dict) and p in curr:
            curr = curr[p]
        else:
            return None
    return curr


def _set_nested_val(cfg_dict: dict[str, Any], key_path: str, val: Any) -> None:
    """Set dot-separated path in nested dictionary."""
    parts = key_path.split(".")
    curr = cfg_dict
    for p in parts[:-1]:
        curr = curr.setdefault(p, {})
    curr[parts[-1]] = val


def expand_grid(spec: Any, rate_scale: float = 1.0) -> list[Any]:
    """Expand grid parameters into list of distinct RunConfig objects per §4.1."""
    # Import RunConfig inside function or rely on spec type
    from rmqbench.spec import RunConfig

    base_dict = spec.model_dump()
    grid = spec.grid or {}

    # Separate variant key from standard dotted keys
    keys = [k for k in grid.keys() if k != "variant"]
    value_lists = [grid[k] for k in keys]
    variants = grid.get("variant", [None])

    combinations = list(itertools.product(*value_lists)) if keys else [()]

    configs: list[RunConfig] = []
    combo_idx = 0

    for variant in variants:
        for combo in combinations:
            cfg_dict = copy.deepcopy(base_dict)
            cfg_dict.pop("grid", None)
            cfg_dict.pop("exclude", None)
            cfg_dict.pop("seed", None)
            cfg_dict.pop("reps", None)
            cfg_dict.pop("name", None)
            cfg_dict.pop("description", None)
            cfg_dict.pop("core", None)

            # Apply variant override if present
            variant_name = ""
            if variant is not None and isinstance(variant, dict):
                v_copy = copy.deepcopy(variant)
                variant_name = str(v_copy.pop("name", ""))
                _deep_merge(cfg_dict, v_copy)

            for k, v in zip(keys, combo):
                _set_nested_val(cfg_dict, k, v)

            # Check exclusion rules
            if spec.exclude:
                excluded = False
                for excl in spec.exclude:
                    if all(_get_nested_val(cfg_dict, ek) == ev for ek, ev in excl.items()):
                        excluded = True
                        break
                if excluded:
                    continue

            # Apply rate scale
            if "workload" in cfg_dict and "rate_total" in cfg_dict["workload"]:
                orig_rate = float(cfg_dict["workload"]["rate_total"])
                cfg_dict["workload"]["rate_total"] = orig_rate * rate_scale

            # Generate deterministic config_id based on parameters
            combo_str = "_".join(f"{k}={_get_nested_val(cfg_dict, k)}" for k in sorted(keys))
            if not combo_str:
                combo_str = "default"
            if variant_name:
                combo_str += f"_variant={variant_name}"
            sig = hashlib.sha256(combo_str.encode("utf-8")).hexdigest()[:8]
            cfg_dict["config_id"] = f"c{combo_idx+1:02d}_{sig}"

            # Label generation
            if spec.label:
                label_str = spec.label
                for placeholder in [
                    "queue.type",
                    "workload.rate_total",
                    "fault.name",
                    "variant.name",
                ]:
                    val = _get_nested_val(cfg_dict, placeholder)
                    if placeholder == "variant.name" and variant_name:
                        val = variant_name
                    if val is not None:
                        label_str = label_str.replace(f"{{{placeholder}}}", str(val))
                cfg_dict["label"] = label_str
            else:
                q_type = cfg_dict.get("queue", {}).get("type", "classic")
                r_tot = int(cfg_dict.get("workload", {}).get("rate_total", 0))
                cfg_dict["label"] = f"{q_type}-{r_tot}"

            configs.append(RunConfig.model_validate(cfg_dict))
            combo_idx += 1

    return configs
