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
    """Polls RabbitMQ management API (fixed 1 Hz grid) and Docker container stats.

    Queue and node samples are taken by one thread on a drift-free schedule
    (``t_k = t_first + k * interval``; overrun ticks are skipped, never bunched).
    Container stats come from one streaming ``docker stats`` reader per container,
    because the non-streaming call blocks ~1-2 s per container and would stretch
    the sampling interval (D23). Failed polls write ``ok=False`` rows with empty
    numbers -- never placeholder values.
    """

    HTTP_TIMEOUT_S = 0.4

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
        self._stat_threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self._preferred_node: str | None = None
        self._auth = (
            getattr(env, "amqp_user", "bench") if env is not None else "bench",
            getattr(env, "amqp_pass", "bench") if env is not None else "bench",
        )

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.queue_file = self.output_dir / "queue_samples.csv"
        self.node_file = self.output_dir / "node_samples.csv"
        self.container_file = self.output_dir / "container_stats.csv"

        self._init_files()

    def _init_files(self) -> None:
        """Write CSV headers if files do not exist."""
        for path, header in (
            (self.queue_file, QUEUE_SAMPLES_HEADER),
            (self.node_file, NODE_SAMPLES_HEADER),
            (self.container_file, CONTAINER_STATS_HEADER),
        ):
            if not path.exists():
                with path.open("w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow(header)

    def _append(self, path: Path, row: list[Any]) -> None:
        with self._lock, path.open("a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)

    def record_queue_sample(
        self,
        t_ns: int | None = None,
        ok: bool = True,
        via_node: str = "",
        queue: str = "bench.q.0",
        leader_or_node: str = "",
        messages_ready: float | None = None,
        messages_unacked: float | None = None,
        consumers: float | None = None,
    ) -> None:
        """Append a queue sample row (``ok=False`` rows carry empty numbers)."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        if not ok:
            messages_ready = messages_unacked = consumers = None
        self._append(self.queue_file, [
            t_now, ok, via_node, queue, leader_or_node,
            _blank(messages_ready), _blank(messages_unacked), _blank(consumers),
        ])

    def record_node_sample(
        self,
        node: str,
        t_ns: int | None = None,
        ok: bool = True,
        running: bool | None = None,
        mem_used_bytes: int | None = None,
        mem_limit_bytes: int | None = None,
        mem_alarm: bool | None = None,
        disk_free_alarm: bool | None = None,
        fd_used: int | None = None,
        fd_total: int | None = None,
    ) -> None:
        """Append a node sample row; unreachable nodes get ``ok=False`` and empty values."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        self._append(self.node_file, [
            t_now, node, ok, _blank(running),
            _blank(mem_used_bytes), _blank(mem_limit_bytes), _blank(mem_alarm),
            _blank(disk_free_alarm), _blank(fd_used), _blank(fd_total),
        ])

    def record_container_stat(
        self,
        container: str,
        t_ns: int | None = None,
        cpu_pct: float | None = None,
        mem_usage_bytes: int | None = None,
        mem_limit_bytes: int | None = None,
    ) -> None:
        """Append a container stat row."""
        t_now = t_ns if t_ns is not None else time.monotonic_ns()
        self._append(self.container_file, [
            t_now, container, _blank(cpu_pct), _blank(mem_usage_bytes), _blank(mem_limit_bytes),
        ])

    # ------------------------------------------------------------------ polling

    def sample_once(self) -> dict[str, Any]:
        """Perform a single queue/node poll (container stats stream separately)."""
        t_ns = time.monotonic_ns()
        with httpx.Client(auth=self._auth, timeout=self.HTTP_TIMEOUT_S) as client:
            self._sample_step(t_ns, client)
        return {"t_ns": t_ns, "status": "ok"}

    def _node_order(self) -> list[str]:
        if self._preferred_node in self.nodes:
            return [self._preferred_node] + [n for n in self.nodes if n != self._preferred_node]
        return list(self.nodes)

    def _sample_step(self, t_ns: int, client: httpx.Client) -> None:
        """Every queue: leader/consumers from the management API (first node that answers), depth from
        the leader's Prometheus endpoint (1-s counters; DEV-010). Then every node via /api/nodes."""
        from rmqbench.faults.queue_info import prometheus_depth

        depth_cache: dict[str, dict[str, tuple[float, float]]] = {}
        for q in self.queues:
            done = False
            for node in self._node_order():
                try:
                    resp = client.get(f"http://{node}:15672/api/queues/%2F/{q}")
                except Exception:
                    continue
                if resp.status_code != 200:
                    continue
                data = resp.json()
                leader = (data.get("leader") or data.get("node") or "").split("@")[-1]
                if not leader:
                    continue
                if leader not in depth_cache:
                    try:
                        depth_cache[leader] = prometheus_depth(leader, self.queues, self.HTTP_TIMEOUT_S, client)
                    except Exception:
                        depth_cache[leader] = {}
                d = depth_cache[leader].get(q)
                if d is None:
                    break  # leader not answering: an honest gap (ok=False), never a stale value
                self._preferred_node = node
                self.record_queue_sample(
                    t_ns=t_ns, ok=True, via_node=leader, queue=q, leader_or_node=leader,
                    messages_ready=d[0], messages_unacked=d[1],
                    consumers=float(data.get("consumers", 0)),
                )
                done = True
                break
            if not done:
                self.record_queue_sample(t_ns=t_ns, ok=False, queue=q)

        node_data: dict[str, dict[str, Any]] = {}
        for node in self._node_order():
            try:
                resp = client.get(f"http://{node}:15672/api/nodes")
            except Exception:
                continue
            if resp.status_code == 200:
                for item in resp.json():
                    node_data[str(item.get("name", "")).split("@")[-1]] = item
                break
        for node in self.nodes:
            d = node_data.get(node)
            if d is None:
                self.record_node_sample(node=node, t_ns=t_ns, ok=False)
                continue
            running = bool(d.get("running", False))
            self.record_node_sample(
                node=node, t_ns=t_ns, ok=True, running=running,
                mem_used_bytes=d.get("mem_used"), mem_limit_bytes=d.get("mem_limit"),
                mem_alarm=d.get("mem_alarm"), disk_free_alarm=d.get("disk_free_alarm"),
                fd_used=d.get("fd_used"), fd_total=d.get("fd_total"),
            )

    def _run_thread(self) -> None:
        """Fixed-grid 1 Hz polling loop (no drift, overrun ticks skipped)."""
        interval_ns = int(self.interval_s * 1e9)
        with httpx.Client(auth=self._auth, timeout=self.HTTP_TIMEOUT_S) as client:
            t_next = time.monotonic_ns()
            while self.running and not self._stop_event.is_set():
                self._sample_step(time.monotonic_ns(), client)
                t_next += interval_ns
                now = time.monotonic_ns()
                if now >= t_next:  # overrun: skip missed slots
                    t_next += ((now - t_next) // interval_ns + 1) * interval_ns
                if self._stop_event.wait(timeout=(t_next - now) / 1e9):
                    break

    def _stats_thread(self, name: str) -> None:
        """Stream ``docker stats`` for one container (~1 Hz), reattaching after restarts."""
        while self.running and not self._stop_event.is_set():
            stream = None
            try:
                container = self.docker_client.containers.get(name)
                stream = container.stats(stream=True, decode=True)
                for stats in stream:
                    if self._stop_event.is_set():
                        break
                    row = _container_row(stats)
                    if row is not None:
                        self.record_container_stat(container=name, t_ns=time.monotonic_ns(), **row)
            except Exception:
                pass
            finally:
                if stream is not None and hasattr(stream, "close"):
                    try:
                        stream.close()
                    except Exception:
                        pass
            if self._stop_event.wait(timeout=self.interval_s):
                break

    def start(self) -> _AwaitableWrapper:
        """Start background polling and container stats streaming."""
        if not self.running:
            self.running = True
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_thread, daemon=True)
            self._thread.start()
            if self.docker_client is not None:
                for c in self.containers:
                    t = threading.Thread(target=self._stats_thread, args=(c,), daemon=True)
                    t.start()
                    self._stat_threads.append(t)
        return _AwaitableWrapper()

    def stop(self) -> _AwaitableWrapper:
        """Stop background telemetry polling."""
        if self.running:
            self.running = False
            self._stop_event.set()
            if self._thread is not None:
                self._thread.join(timeout=3.0)
                self._thread = None
            for t in self._stat_threads:
                t.join(timeout=3.0)
            self._stat_threads = []
        return _AwaitableWrapper()


def _blank(v: Any) -> Any:
    return "" if v is None else v


def _container_row(stats: dict[str, Any]) -> dict[str, Any] | None:
    """cpu_pct = (d cpu_total / d system_cpu) * online_cpus * 100; mem = usage - inactive_file (§6.1)."""
    cpu = stats.get("cpu_stats") or {}
    pre = stats.get("precpu_stats") or {}
    sys_now = cpu.get("system_cpu_usage")
    sys_pre = pre.get("system_cpu_usage")
    if not sys_now or not sys_pre:
        return None  # first frame has no previous sample, or container stopped
    cpu_delta = (cpu.get("cpu_usage") or {}).get("total_usage", 0) - (pre.get("cpu_usage") or {}).get("total_usage", 0)
    sys_delta = sys_now - sys_pre
    if sys_delta <= 0:
        return None
    online = cpu.get("online_cpus") or len((cpu.get("cpu_usage") or {}).get("percpu_usage") or []) or 1
    mem = stats.get("memory_stats") or {}
    inner = mem.get("stats") or {}
    inactive = inner.get("inactive_file", inner.get("total_inactive_file", 0))
    usage = mem.get("usage")
    return {
        "cpu_pct": max(0.0, cpu_delta / sys_delta * online * 100.0),
        "mem_usage_bytes": (usage - inactive) if usage is not None else None,
        "mem_limit_bytes": mem.get("limit"),
    }


TelemetrySampler = Sampler
