"""Worker telemetry: CPU usage, event loop lag, and in-flight tracking."""

from __future__ import annotations

import asyncio
import csv
import math
import time
from pathlib import Path
from types import TracebackType
from typing import Self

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
    # consumers only (for the live demo dashboard, §6.7): cumulative redelivered deliveries and the
    # nearest-rank p50/p99 end-to-end latency of the deliveries received in this 1-s interval
    "redelivered",
    "lat_p50_ms",
    "lat_p99_ms",
]


def nearest_rank_p99(values: list[float]) -> float:
    """Compute 99th percentile using nearest-rank formula."""
    if not values:
        return 0.0
    sorted_v = sorted(values)
    idx = math.ceil(0.99 * len(sorted_v)) - 1
    idx = max(0, min(idx, len(sorted_v) - 1))
    return sorted_v[idx]


def _nearest_rank(values: list[float], q: float) -> float:
    v = sorted(values)
    return v[max(0, min(len(v) - 1, math.ceil(q * len(v)) - 1))]


class WorkerStats:
    """Collects and flushes 1 Hz worker metrics to CSV."""

    def __init__(
        self,
        output_file_or_role: Path | str | None = None,
        idx_or_role: int | str = 0,
        out_path: Path | str | None = None,
        *,
        role: str | None = None,
        worker_id: int | None = None,
        idx: int | None = None,
        output_file: Path | str | None = None,
    ) -> None:
        resolved_role = role
        resolved_worker_id = worker_id if worker_id is not None else idx

        if output_file is not None:
            self.output_file = Path(output_file)
            if resolved_role is None:
                resolved_role = "producer"
            if resolved_worker_id is None:
                resolved_worker_id = int(idx_or_role) if isinstance(idx_or_role, int) else 0
        elif output_file_or_role is not None:
            if isinstance(output_file_or_role, Path) or (
                isinstance(output_file_or_role, str)
                and ("/" in output_file_or_role or output_file_or_role.endswith(".csv"))
            ):
                self.output_file = Path(output_file_or_role)
                if resolved_role is None:
                    resolved_role = "producer"
                if resolved_worker_id is None:
                    resolved_worker_id = int(idx_or_role) if isinstance(idx_or_role, int) else 0
            else:
                resolved_role = str(output_file_or_role)
                if resolved_worker_id is None:
                    resolved_worker_id = int(idx_or_role) if isinstance(idx_or_role, int) else 0
                base_dir = Path(out_path) if out_path is not None else Path(".")
                if base_dir.is_dir() or not str(base_dir).endswith(".csv"):
                    self.output_file = base_dir / f"worker_stats-{resolved_role}{resolved_worker_id}.csv"
                else:
                    self.output_file = base_dir
        else:
            resolved_role = role or "producer"
            resolved_worker_id = (
                worker_id if worker_id is not None else (idx if idx is not None else 0)
            )
            base_dir = Path(out_path) if out_path is not None else Path(".")
            if base_dir.is_dir() or not str(base_dir).endswith(".csv"):
                self.output_file = base_dir / f"worker_stats-{resolved_role}{resolved_worker_id}.csv"
            else:
                self.output_file = base_dir

        self.role = resolved_role or "producer"
        self.worker_id = resolved_worker_id if resolved_worker_id is not None else 0

        self.output_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.output_file.exists():
            with self.output_file.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(WORKER_STATS_COLUMNS)

        # Telemetry state counters (updated by worker)
        self.inflight: float = 0.0
        self.sent: float = 0.0
        self.acked: float = 0.0
        self.nacked: float = 0.0
        self.unknown: float = 0.0
        self.blocked_ms: float = 0.0
        self.pacer_lag_ms_max: float = 0.0
        self.skipped_slots: float = 0.0
        self.delivered: float = 0.0
        self.ack_failed: float = 0.0
        self.link_state: str = "DOWN"
        self.redelivered: float = 0.0
        self._lat_ms: list[float] = []

        # Background probe & writer state
        self._lag_samples: list[float] = []
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._last_wall = time.monotonic()
        self._last_proc = time.process_time()

    def record_row(
        self,
        t_ns: int | None = None,
        cpu_pct: float = 10.0,
        inflight: float | str = 0.0,
        sent: float | str = 0.0,
        acked: float | str = 0.0,
        nacked: float | str = 0.0,
        unknown: float | str = 0.0,
        blocked_ms: float | str = 0.0,
        pacer_lag_ms_max: float | str = 0.0,
        loop_lag_ms_p99: float | str = 0.0,
        skipped_slots: float | str = 0.0,
        delivered: float | str = 0.0,
        ack_failed: float | str = 0.0,
        link_state: str = "UP",
        role: str | None = None,
        worker_id: int | None = None,
    ) -> None:
        """Write single stat line to CSV."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        r = role if role is not None else self.role
        wid = worker_id if worker_id is not None else self.worker_id
        with self.output_file.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                t_now,
                r,
                wid,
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
                "",
                "",
                "",
            ])

    def record_delivery(self, latency_ms: float, redelivered: bool) -> None:
        """Consumer hook: one delivery (feeds the per-interval latency and the redelivered counter)."""
        self._lat_ms.append(latency_ms)
        if redelivered:
            self.redelivered += 1

    async def _probe_loop(self) -> None:
        """Loop-lag probe: await sleep(0.01) repeatedly, recording lag."""
        probe_interval = 0.01
        while not self._stop_event.is_set():
            t0 = time.monotonic()
            try:
                await asyncio.sleep(probe_interval)
            except asyncio.CancelledError:
                break
            t1 = time.monotonic()
            lag_ms = max(0.0, ((t1 - t0) - probe_interval) * 1000.0)
            self._lag_samples.append(lag_ms)

    async def _writer_loop(self) -> None:
        """1 Hz periodic writer calculating cpu_pct and loop_lag_ms_p99."""
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                break

            now_wall = time.monotonic()
            now_proc = time.process_time()
            delta_wall = now_wall - self._last_wall
            delta_proc = now_proc - self._last_proc
            cpu_pct = (delta_proc / delta_wall * 100.0) if delta_wall > 0 else 0.0
            self._last_wall = now_wall
            self._last_proc = now_proc

            samples = self._lag_samples
            self._lag_samples = []
            loop_lag_p99 = nearest_rank_p99(samples)

            t_now = time.monotonic_ns()
            lat_samples, self._lat_ms = self._lat_ms, []
            lat = (["", ""] if not lat_samples
                   else [round(_nearest_rank(lat_samples, 0.50), 3), round(_nearest_rank(lat_samples, 0.99), 3)])

            if self.role == "producer":
                row = [
                    t_now,
                    self.role,
                    self.worker_id,
                    round(cpu_pct, 2),
                    self.inflight,
                    self.sent,
                    self.acked,
                    self.nacked,
                    self.unknown,
                    round(self.blocked_ms, 3),
                    round(self.pacer_lag_ms_max, 3),
                    round(loop_lag_p99, 3),
                    self.skipped_slots,
                    "",  # delivered empty for producers
                    "",  # ack_failed empty for producers
                    self.link_state,
                    "", "", "",  # consumer-only columns
                ]
            else:
                row = [
                    t_now,
                    self.role,
                    self.worker_id,
                    round(cpu_pct, 2),
                    "",  # inflight empty for consumers
                    "",  # sent empty
                    "",  # acked empty
                    "",  # nacked empty
                    "",  # unknown empty
                    "",  # blocked_ms empty
                    "",  # pacer_lag_ms_max empty
                    round(loop_lag_p99, 3),
                    "",  # skipped_slots empty
                    self.delivered,
                    self.ack_failed,
                    self.link_state,
                    self.redelivered,
                    *lat,
                ]

            with self.output_file.open("a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(row)

            # Reset interval-scoped peak
            self.pacer_lag_ms_max = 0.0
            self.blocked_ms = 0.0

    def start(self) -> None:
        """Start background probe and writer tasks."""
        self._stop_event.clear()
        self._last_wall = time.monotonic()
        self._last_proc = time.process_time()
        self._tasks.append(asyncio.create_task(self._probe_loop()))
        self._tasks.append(asyncio.create_task(self._writer_loop()))

    async def stop(self) -> None:
        """Stop background tasks."""
        self._stop_event.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def __aenter__(self) -> Self:
        self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.stop()


WorkerStatsMonitor = WorkerStats
