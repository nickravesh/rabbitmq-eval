"""Multiprocessing IPC control structures between orchestrator and workers."""

from __future__ import annotations

import multiprocessing as mp
import threading
import time
from typing import Any


class WorkerControl:
    """IPC coordination primitives for child worker processes."""

    def __init__(
        self,
        n_producers_or_use_mp: int | bool = 1,
        n_consumers: int = 1,
        ctx: Any = None,
        use_mp: bool = True,
    ) -> None:
        if isinstance(n_producers_or_use_mp, bool):
            use_mp = n_producers_or_use_mp
            n_producers = 1
        else:
            n_producers = int(n_producers_or_use_mp)

        self.n_producers = n_producers
        self.n_consumers = n_consumers

        if ctx is None and use_mp:
            ctx = mp.get_context("spawn")

        if ctx is not None:
            self.t_start_ns = ctx.Value("q", 0)
            self.producers_stop_at_ns = ctx.Value("q", 0)
            # Latest t_recv_ns seen by any consumer (drain rule §5.4); single 8-byte
            # store per delivery, so no lock is needed.
            self.last_recv_ns = ctx.Value("q", 0, lock=False)
            # Per-consumer count of rejected messages (bad magic / foreign run_tag, §5.3).
            self.unexpected = ctx.Array("q", max(1, n_consumers))
            self.stop_event = ctx.Event()
            self.drain_event = ctx.Event()
            self.crash_events = [ctx.Event() for _ in range(max(1, n_consumers))]
            self.ready_event = ctx.Event()
            self.ready_events = {
                f"producer_{i}": ctx.Event() for i in range(n_producers)
            }
            self.ready_events.update({
                f"consumer_{i}": ctx.Event() for i in range(n_consumers)
            })
        else:
            self.t_start_ns = mp.Value("q", 0)
            self.producers_stop_at_ns = mp.Value("q", 0)
            self.last_recv_ns = mp.Value("q", 0, lock=False)
            self.unexpected = mp.Array("q", max(1, n_consumers))
            self.stop_event = threading.Event()
            self.drain_event = threading.Event()
            self.crash_events = [threading.Event() for _ in range(max(1, n_consumers))]
            self.ready_event = threading.Event()
            self.ready_events = {
                f"producer_{i}": threading.Event() for i in range(n_producers)
            }
            self.ready_events.update({
                f"consumer_{i}": threading.Event() for i in range(n_consumers)
            })

    @property
    def crash_event(self) -> Any:
        """First crash event for compatibility with single-consumer tests."""
        return self.crash_events[0]

    def request_stop(self) -> None:
        """Signal consumers to terminate after backlog drain."""
        self.stop_event.set()

    def request_drain(self) -> None:
        """Signal consumers that production completed, drop processing_ms to 0."""
        self.drain_event.set()

    def request_crash(self, consumer_idx: int = 0) -> None:
        """Signal a consumer to inject crash and terminate via os._exit(137)."""
        if 0 <= consumer_idx < len(self.crash_events):
            self.crash_events[consumer_idx].set()

    def set_ready(self) -> None:
        """Signal global readiness (backwards compatibility)."""
        self.ready_event.set()
        for ev in self.ready_events.values():
            ev.set()

    def set_worker_ready(self, role: str, idx: int) -> None:
        """Signal readiness for a specific worker process."""
        key = f"{role}_{idx}"
        if key in self.ready_events:
            self.ready_events[key].set()
        if all(ev.is_set() for ev in self.ready_events.values()):
            self.ready_event.set()

    def wait_all_ready(self, timeout: float = 30.0) -> bool:
        """Wait for all workers to signal readiness before setting t_start_ns."""
        deadline = time.monotonic() + timeout
        for ev in self.ready_events.values():
            remaining = max(0.01, deadline - time.monotonic())
            if not ev.wait(timeout=remaining):
                return False
        self.ready_event.set()
        return True
