"""Clock probe tool for verifying monotonic clock continuity across containers.

Usage:
    # Print current container clock readings as JSON
    python -m rmqbench.tools.clock_probe

    # Compare current container reading against a previous container reading
    python -m rmqbench.tools.clock_probe --compare-json '{"monotonic_ns": ...}'
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import Any


def read_clock() -> dict[str, Any]:
    """Read Linux /proc/uptime and time.monotonic_ns() and compute deviation."""
    uptime_path = "/proc/uptime"
    if not os.path.exists(uptime_path):
        # Fallback for systems without /proc/uptime (e.g. host macOS if run locally)
        uptime_s = time.monotonic_ns() / 1_000_000_000.0
    else:
        with open(uptime_path, "r", encoding="utf-8") as f:
            uptime_s = float(f.read().split()[0])

    monotonic_ns = time.monotonic_ns()
    monotonic_s = monotonic_ns / 1_000_000_000.0
    diff_s = abs(monotonic_s - uptime_s)
    return {
        "monotonic_ns": monotonic_ns,
        "uptime_s": uptime_s,
        "monotonic_s": monotonic_s,
        "diff_s": diff_s,
        "diff_valid": diff_s < 2.0,
    }


def compare_readings(first: dict[str, Any], second: dict[str, Any]) -> tuple[bool, list[str]]:
    """Compare clock readings from two separate container invocations."""
    errors: list[str] = []
    if not first.get("diff_valid", False):
        errors.append(f"Container 1 diff |mono - uptime| >= 2.0s: {first.get('diff_s'):.4f}s")
    if not second.get("diff_valid", False):
        errors.append(f"Container 2 diff |mono - uptime| >= 2.0s: {second.get('diff_s'):.4f}s")

    gap_ns = second["monotonic_ns"] - first["monotonic_ns"]
    gap_s = gap_ns / 1_000_000_000.0

    if gap_ns <= 0:
        errors.append(
            f"Container 2 reading ({second['monotonic_ns']}) not greater than Container 1 ({first['monotonic_ns']})"
        )
    if gap_s > 60.0:
        errors.append(f"Gap between container readings exceeds 60s: {gap_s:.2f}s")

    return len(errors) == 0, errors


def main() -> None:
    current = read_clock()

    if "--compare-json" in sys.argv:
        idx = sys.argv.index("--compare-json")
        if idx + 1 >= len(sys.argv):
            print("ERROR: Missing JSON argument for --compare-json", file=sys.stderr)
            sys.exit(2)
        try:
            prev = json.loads(sys.argv[idx + 1])
        except Exception as e:
            print(f"ERROR: Failed to parse JSON argument: {e}", file=sys.stderr)
            sys.exit(2)

        success, errors = compare_readings(prev, current)
        print("=== Clock Continuity Verification ===")
        print(
            f"Container 1 (bench):     mono_ns={prev['monotonic_ns']}, uptime_s={prev['uptime_s']:.4f}, diff={prev['diff_s']:.4f}s"
        )
        print(
            f"Container 2 (transient): mono_ns={current['monotonic_ns']}, uptime_s={current['uptime_s']:.4f}, diff={current['diff_s']:.4f}s"
        )
        gap_s = (current["monotonic_ns"] - prev["monotonic_ns"]) / 1_000_000_000.0
        print(f"Inter-container gap:     {gap_s:.4f}s (valid range: 0s < gap < 60s)")

        if not success:
            print("CLOCK VERIFICATION FAILED:", file=sys.stderr)
            for err in errors:
                print(f"  - {err}", file=sys.stderr)
            sys.exit(1)
        else:
            print("PASS: Single Linux kernel monotonic clock verified across containers.")
            sys.exit(0)
    else:
        # Standalone probe output
        print(json.dumps(current))
        if not current["diff_valid"]:
            sys.exit(1)


if __name__ == "__main__":
    main()
