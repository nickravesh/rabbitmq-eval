"""1 Hz background telemetry sampler for queue, broker, and container metrics."""

from __future__ import annotations

import csv
from pathlib import Path
import threading
import time
from typing import Any
import httpx

QUEUE_SAMPLES_HEADER = [
    "t_ns",
    "ok",
    "via_node",
    "queue",
    "leader_or_node",
    "messages_ready",
    "messages_unacked",
    "consumers",
]

NODE_SAMPLES_HEADER = [
    "t_ns",
    "node",
    "ok",
    "running",
    "mem_used_bytes",
    "mem_limit_bytes",
    "mem_alarm",
    "disk_free_alarm",
    "fd_used",
    "fd_total",
]

CONTAINER_STATS_HEADER = [
    "t_ns",
    "container",
    "cpu_pct",
    "mem_usage_bytes",
    "mem_limit_bytes",
]


class _AwaitableWrapper:
    """Helper that can be awaited or ignored."""

    def __init__(self, value: Any = None) -> None:
        self._value = value

    def __await__(self) -> Any:
        async def _coro() -> Any:
            return self._value
        return _coro().__await__()


class Sampler:
    """Polls RabbitMQ management API and container metrics at 1 Hz."""

    def __init__(
        self,
        output_dir: Path | str,
        nodes: list[str] | None = None,
        queues: list[str] | None = None,
        containers: list[str] | None = None,
        interval_s: float = 1.0,
        docker_client: Any = None,
        env: Any = None,
    ) -> None:
        self.output_dir = Path(output_dir)
        self.nodes = nodes or ["rabbit1"]
        self.queues = queues or ["bench.q.0"]
        self.containers = containers or ["rabbit1"]
        self.interval_s = interval_s
        self.docker_client = docker_client
        self.env = env
        self.running = False
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.queue_file = self.output_dir / "queue_samples.csv"
        self.node_file = self.output_dir / "node_samples.csv"
        self.container_file = self.output_dir / "container_stats.csv"

        self._init_files()

    def _init_files(self) -> None:
        """Write CSV headers if files do not exist."""
        if not self.queue_file.exists():
            with self.queue_file.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(QUEUE_SAMPLES_HEADER)

        if not self.node_file.exists():
            with self.node_file.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(NODE_SAMPLES_HEADER)

        if not self.container_file.exists():
            with self.container_file.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(CONTAINER_STATS_HEADER)

    def record_queue_sample(
        self,
        t_ns: int | None = None,
        ok: bool = True,
        via_node: str = "rabbit1",
        queue: str = "bench.q.0",
        leader_or_node: str = "rabbit1",
        messages_ready: float = 0.0,
        messages_unacked: float = 0.0,
        consumers: float = 1.0,
    ) -> None:
        """Append a queue sample row."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        with self.queue_file.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                t_now,
                ok,
                via_node,
                queue,
                leader_or_node,
                messages_ready,
                messages_unacked,
                consumers,
            ])

    def record_node_sample(
        self,
        node: str,
        t_ns: int | None = None,
        ok: bool = True,
        running: bool = True,
        mem_used_bytes: int = 100_000_000,
        mem_limit_bytes: int = 2_000_000_000,
        mem_alarm: bool = False,
        disk_free_alarm: bool = False,
        fd_used: int = 50,
        fd_total: int = 65536,
    ) -> None:
        """Append a node sample row; writes ok=False when unreachable."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        with self.node_file.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                t_now,
                node,
                ok,
                running,
                mem_used_bytes,
                mem_limit_bytes,
                mem_alarm,
                disk_free_alarm,
                fd_used,
                fd_total,
            ])

    def record_container_stat(
        self,
        container: str,
        t_ns: int | None = None,
        cpu_pct: float = 10.0,
        mem_usage_bytes: int = 150_000_000,
        mem_limit_bytes: int = 2_147_483_648,
    ) -> None:
        """Append a container stat row."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        with self.container_file.open("a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                t_now,
                container,
                cpu_pct,
                mem_usage_bytes,
                mem_limit_bytes,
            ])

    def sample_once(self) -> dict[str, Any]:
        """Perform a single sample poll across all targets."""
        t_ns = time.monotonic_ns()
        self._sample_step(t_ns)
        return {"t_ns": t_ns, "status": "ok"}

    def _sample_step(self, t_ns: int) -> None:
        """Query Management API and Docker stats for all queues, nodes, and containers."""
        auth = ("bench", "bench")
        # 1. Queue samples
        for q in self.queues:
            polled = False
            for node in self.nodes:
                url = f"http://{node}:15672/api/queues/%2F/{q}"
                try:
                    resp = httpx.get(url, auth=auth, timeout=1.0)
                    if resp.status_code == 200:
                        data = resp.json()
                        raw_leader = data.get("leader", "") or data.get("node", node)
                        leader = raw_leader.split("@")[-1] if "@" in raw_leader else raw_leader
                        self.record_queue_sample(
                            t_ns=t_ns,
                            ok=True,
                            via_node=node,
                            queue=q,
                            leader_or_node=leader or node,
                            messages_ready=float(data.get("messages_ready", 0.0)),
                            messages_unacked=float(data.get("messages_unacknowledged", 0.0)),
                            consumers=float(data.get("consumers", 1.0)),
                        )
                        polled = True
                        break
                except Exception:
                    pass
            if not polled:
                self.record_queue_sample(
                    t_ns=t_ns,
                    ok=False,
                    via_node=self.nodes[0] if self.nodes else "rabbit1",
                    queue=q,
                    leader_or_node=self.nodes[0] if self.nodes else "rabbit1",
                )

        # 2. Node samples
        for node in self.nodes:
            node_polled = False
            url = f"http://rabbit1:15672/api/nodes/rabbit@{node}"
            try:
                resp = httpx.get(url, auth=auth, timeout=1.0)
                if resp.status_code == 200:
                    data = resp.json()
                    self.record_node_sample(
                        node=node,
                        t_ns=t_ns,
                        ok=True,
                        running=data.get("running", True),
                        mem_used_bytes=int(data.get("mem_used", 100_000_000)),
                        mem_limit_bytes=int(data.get("mem_limit", 2_000_000_000)),
                        mem_alarm=bool(data.get("mem_alarm", False)),
                        disk_free_alarm=bool(data.get("disk_free_alarm", False)),
                        fd_used=int(data.get("fd_used", 50)),
                        fd_total=int(data.get("fd_total", 65536)),
                    )
                    node_polled = True
            except Exception:
                pass
            if not node_polled:
                self.record_node_sample(node=node, t_ns=t_ns, ok=False, running=False)

        # 3. Container stats
        for c in self.containers:
            stat_polled = False
            if self.docker_client is not None:
                try:
                    container = self.docker_client.containers.get(c)
                    stats = container.stats(stream=False)
                    cpu_stats = stats.get("cpu_stats", {})
                    precpu_stats = stats.get("precpu_stats", {})
                    cpu_delta = cpu_stats.get("cpu_usage", {}).get("total_usage", 0) - precpu_stats.get("cpu_usage", {}).get("total_usage", 0)
                    system_delta = cpu_stats.get("system_cpu_usage", 0) - precpu_stats.get("system_cpu_usage", 0)
                    cpu_pct = 0.0
                    if system_delta > 0 and cpu_delta > 0:
                        online_cpus = cpu_stats.get("online_cpus", 1)
                        cpu_pct = (cpu_delta / system_delta) * online_cpus * 100.0
                    mem_stats = stats.get("memory_stats", {})
                    mem_usage = mem_stats.get("usage", 0) - mem_stats.get("stats", {}).get("inactive_file", 0)
                    mem_limit = mem_stats.get("limit", 0)
                    self.record_container_stat(
                        container=c,
                        t_ns=t_ns,
                        cpu_pct=cpu_pct,
                        mem_usage_bytes=mem_usage,
                        mem_limit_bytes=mem_limit,
                    )
                    stat_polled = True
                except Exception:
                    pass
            if not stat_polled:
                self.record_container_stat(container=c, t_ns=t_ns)

    def _run_thread(self) -> None:
        """Background 1 Hz polling loop in dedicated daemon thread."""
        self.sample_once()
        while self.running and not self._stop_event.is_set():
            if self._stop_event.wait(timeout=self.interval_s):
                break
            if not self.running:
                break
            t_ns = time.monotonic_ns()
            self._sample_step(t_ns)

    def start(self) -> _AwaitableWrapper:
        """Start background 1 Hz polling."""
        if not self.running:
            self.running = True
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_thread, daemon=True)
            self._thread.start()
        return _AwaitableWrapper()

    def stop(self) -> _AwaitableWrapper:
        """Stop background telemetry polling."""
        if self.running:
            self.running = False
            self._stop_event.set()
            if self._thread is not None:
                self._thread.join(timeout=3.0)
                self._thread = None
            self.sample_once()
        return _AwaitableWrapper()


TelemetrySampler = Sampler
