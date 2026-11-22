"""Multiprocessing IPC control structures between orchestrator and workers."""

from __future__ import annotations

import multiprocessing as mp
import threading


class WorkerControl:
    """IPC coordination primitives for child worker processes."""

    def __init__(self, use_mp: bool = False) -> None:
        event_cls = mp.Event if use_mp else threading.Event
        self.stop_event = event_cls()
        self.drain_event = event_cls()
        self.crash_event = event_cls()
        self.ready_event = event_cls()

    def request_stop(self) -> None:
        self.stop_event.set()

    def request_drain(self) -> None:
        self.drain_event.set()

    def request_crash(self) -> None:
        self.crash_event.set()

    def set_ready(self) -> None:
        self.ready_event.set()
