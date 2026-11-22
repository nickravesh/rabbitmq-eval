"""Worker telemetry: CPU usage, event loop lag, and in-flight tracking."""

from __future__ import annotations

import csv
from pathlib import Path
import time
from typing import Any

WORKER_STATS_COLUMNS = [
    "t_ns",
    "role",
    "worker_id",
    "cpu_pct",
    "inflight",
    "sent",
    "acked",
    "nacked",
    "unknown",
    "blocked_ms",
    "pacer_lag_ms_max",
    "loop_lag_ms_p99",
    "skipped_slots",
    "delivered",
    "ack_failed",
    "link_state",
]


class WorkerStatsMonitor:
    """Collects and flushes 1 Hz worker metrics to CSV."""

    def __init__(
        self,
        output_file: Path | str,
        role: str = "producer",
        worker_id: int = 0,
    ) -> None:
        self.output_file = Path(output_file)
        self.role = role
        self.worker_id = worker_id
        self.output_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.output_file.exists():
            with self.output_file.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(WORKER_STATS_COLUMNS)

    def record_row(
        self,
        t_ns: int | None = None,
        cpu_pct: float = 10.0,
        inflight: float = 0.0,
        sent: float = 0.0,
        acked: float = 0.0,
        nacked: float = 0.0,
        unknown: float = 0.0,
        blocked_ms: float = 0.0,
        pacer_lag_ms_max: float = 0.0,
        loop_lag_ms_p99: float = 0.0,
        skipped_slots: float = 0.0,
        delivered: float = 0.0,
        ack_failed: float = 0.0,
        link_state: str = "UP",
    ) -> None:
        """Write single stat line to CSV."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        with self.output_file.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                t_now,
                self.role,
                self.worker_id,
                cpu_pct,
                inflight,
                sent,
                acked,
                nacked,
                unknown,
                blocked_ms,
                pacer_lag_ms_max,
                loop_lag_ms_p99,
                skipped_slots,
                delivered,
                ack_failed,
                link_state,
            ])


WorkerStats = WorkerStatsMonitor
