"""Monotonic JSONL event logger with closed event set."""

from __future__ import annotations

import json
from pathlib import Path
import time
from typing import Any, Iterable

CLOSED_EVENT_SET = {
    "run_start",
    "env_reset_start",
    "env_reset_done",
    "topology_declared",
    "worker_ready",
    "t_start",
    "warmup_end",
    "fault_step",
    "t_fault",
    "connection_lost",
    "connection_restored",
    "consumer_cancelled",      # broker basic.cancel (queue's node down / queue deleted) (DEV-015)
    "consumer_resubscribed",   # consumer re-registered after a broker cancel (DEV-015)
    "crash_injected",
    "producers_stop",
    "drain_start",
    "drain_done",
    "run_end",
    "run_failed",
}
EVENT_NAMES = CLOSED_EVENT_SET


class EventLog:
    """Logs lifecycle and state change events with monotonic nanosecond timestamps."""

    def __init__(self, path: Path | str, src: str = "orchestrator") -> None:
        self.path = Path(path)
        self.src = src
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Ensure file exists
        if not self.path.exists():
            self.path.touch()

    def emit(self, event: str, **kwargs: Any) -> int:
        """Emit an event record to the log.

        Raises ValueError if event name is not in CLOSED_EVENT_SET.
        """
        if event not in CLOSED_EVENT_SET:
            raise ValueError(f"Event '{event}' is not in closed event set: {sorted(CLOSED_EVENT_SET)}")
        t_ns = time.monotonic_ns()
        record = {
            "t_ns": t_ns,
            "src": self.src,
            "event": event,
            "data": kwargs,
        }
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
        return t_ns


def read_events(paths: Path | str | Iterable[Path | str]) -> list[dict[str, Any]]:
    """Read event records from one or more event log JSONL files."""
    if isinstance(paths, (str, Path)):
        file_list = [Path(paths)]
    else:
        file_list = [Path(p) for p in paths]

    records: list[dict[str, Any]] = []
    for fpath in file_list:
        if not fpath.exists():
            continue
        with fpath.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))

    records.sort(key=lambda r: r.get("t_ns", 0))
    return records
