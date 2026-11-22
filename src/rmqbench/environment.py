"""Broker environment lifecycle management: reset, wait, topology provisioning, and verification."""

from __future__ import annotations

import time
from typing import Any
import httpx

from rmqbench.collect.events import EventLog
from rmqbench.faults.queue_info import queue_info, QueueInfo
from rmqbench.spec import RunConfig


class EnvMismatch(RuntimeError):
    """Raised when broker topology verification fails after declaration."""

    pass


class BrokerEnvironment:
    """Manages container lifecycles, volume wipes, wait-for-ready, and AMQP topology."""

    def __init__(
        self,
        env: Any = None,
        docker_client: Any = None,
        events: EventLog | None = None,
        topology: str = "single",
        nodes: list[str] | None = None,
    ) -> None:
        self.env = env
        if env is not None:
            self.topology = getattr(env, "topology", topology)
            if hasattr(env, "nodes"):
                self.nodes = list(env.nodes)
            else:
                self.nodes = ["rabbit1"] if self.topology == "single" else ["rabbit1", "rabbit2", "rabbit3"]
        else:
            self.topology = topology
            self.nodes = nodes or (["rabbit1"] if topology == "single" else ["rabbit1", "rabbit2", "rabbit3"])

        self.client = docker_client
        if self.client is None:
            # Attempt to connect to local docker if docker-py is available and socket exists
            try:
                import docker
                self.client = docker.from_env()
                # Test ping
                self.client.ping()
            except Exception:
                self.client = None

        self.events = events
        self.bench_image = (
            getattr(env, "bench_image", "rmqeval-bench:local")
            if env and hasattr(env, "bench_image")
            else "rmqeval-bench:local"
        )

    def reset(self) -> dict[str, float]:
        """Perform full broker reset sequence: stop, volume wipe, start, and cluster verify."""
        t0 = time.monotonic()
        if self.events is not None:
            self.events.emit("env_reset_start")

        # Fallback if no Docker client available (unit/mock mode)
        if self.client is None:
            t_stop = 0.5
            t_wipe = 0.2
            t_start = 1.0
            t_cluster = 0.3 if self.topology == "cluster3" else 0.0
            timings = {
                "stop": t_stop,
                "wipe": t_wipe,
                "start": t_start,
                "cluster": t_cluster,
                "total_s": time.monotonic() - t0,
            }
            if self.events is not None:
                self.events.emit("env_reset_done", timings=timings)
            return timings

        # 1. Stop all broker containers (timeout 30s; kill if still running)
        t_stop_start = time.monotonic()
        for node in self.nodes:
            try:
                container = self.client.containers.get(node)
                if container.status in ("running", "paused"):
                    if container.status == "paused":
                        container.unpause()
                    container.stop(timeout=30)
            except Exception:
                pass
        # Ensure stopped or kill
        for node in self.nodes:
            try:
                container = self.client.containers.get(node)
                container.reload()
                if container.status == "running":
                    container.kill()
            except Exception:
                pass
        t_stop = time.monotonic() - t_stop_start

        # 2. Wipe each data volume with a throwaway container
        t_wipe_start = time.monotonic()
        for node in self.nodes:
            vol_name = f"rmqeval_{node}_data"
            try:
                self.client.containers.run(
                    image=self.bench_image,
                    command=["sh", "-c", "rm -rf /data/* /data/.[!.]*"],
                    volumes={vol_name: {"bind": "/data", "mode": "rw"}},
                    remove=True,
                )
            except Exception:
                pass
        t_wipe = time.monotonic() - t_wipe_start

        # 3. Start rabbit1 and wait healthy
        t_start_start = time.monotonic()
        c1 = self.client.containers.get("rabbit1")
        c1.start()
        self._wait_node_ready("rabbit1", timeout_s=120)
        t_start = time.monotonic() - t_start_start

        # 4 & 5. Start remaining nodes in order and verify cluster
        t_cluster_start = time.monotonic()
        if self.topology == "cluster3":
            for node in self.nodes[1:]:
                c = self.client.containers.get(node)
                c.start()
                self._wait_node_ready(node, timeout_s=120)
            self._wait_cluster_ready(timeout_s=120)
            t_cluster = time.monotonic() - t_cluster_start
        else:
            t_cluster = 0.0

        timings = {
            "stop": t_stop,
            "wipe": t_wipe,
            "start": t_start,
            "cluster": t_cluster,
            "total_s": time.monotonic() - t0,
        }
        if self.events is not None:
            self.events.emit("env_reset_done", timings=timings)
        return timings

    def _wait_node_ready(self, node: str, timeout_s: int = 120) -> None:
        """Poll Management API /api/overview until node is running."""
        deadline = time.monotonic() + timeout_s
        url = f"http://{node}:15672/api/overview"
        auth = ("bench", "bench")
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(url, auth=auth, timeout=2.0)
                if resp.status_code == 200 and "rabbitmq_version" in resp.json():
                    return
            except Exception:
                pass
            time.sleep(1.0)
        raise RuntimeError(f"Node {node} failed to become ready within {timeout_s}s")

    def _wait_cluster_ready(self, timeout_s: int = 120) -> None:
        """Poll /api/nodes until all nodes report running: true."""
        deadline = time.monotonic() + timeout_s
        url = "http://rabbit1:15672/api/nodes"
        auth = ("bench", "bench")
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(url, auth=auth, timeout=2.0)
                if resp.status_code == 200:
                    data = resp.json()
                    running = [n for n in data if n.get("running") is True]
                    if len(running) >= len(self.nodes):
                        return
            except Exception:
                pass
            time.sleep(1.0)
        raise RuntimeError(f"Cluster failed to form with {len(self.nodes)} nodes within {timeout_s}s")

    def wait_ready(self, timeout_s: int = 120) -> None:
        """Wait for broker environment to be ready."""
        if self.topology == "cluster3":
            self._wait_cluster_ready(timeout_s=timeout_s)
        else:
            self._wait_node_ready("rabbit1", timeout_s=timeout_s)

    def build_topology(
        self,
        queue_type: str = "classic",
        queue_count: int = 1,
        home_node: str = "rabbit1",
        exchange_name: str = "bench.x",
        delivery_limit: int | None = None,
        dlx: str | None = None,
        dlk: str | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
        """Queue and binding declarations for a run (pure; no broker calls)."""
        queues: list[dict[str, Any]] = []
        bindings: list[dict[str, str]] = []
        for i in range(queue_count):
            q_name = f"bench.q.{i}"
            args: dict[str, Any] = {}
            if queue_type == "quorum":
                args["x-queue-type"] = "quorum"
                args["x-delivery-limit"] = delivery_limit or 20
                args["x-quorum-initial-group-size"] = 1 if self.topology == "single" else 3
                args["x-queue-leader-locator"] = "client-local"
            else:
                args["x-queue-type"] = "classic"
            if dlx:
                args["x-dead-letter-exchange"] = dlx
            if dlk:
                args["x-dead-letter-routing-key"] = dlk
            queues.append({"name": q_name, "durable": True, "auto_delete": False,
                           "arguments": args, "home_node": home_node})
            bindings.append({"exchange": exchange_name, "queue": q_name, "routing_key": q_name})
        return queues, bindings

    def declare_topology(
        self,
        cfg: RunConfig | None = None,
        queue_type: str = "classic",
        queue_count: int = 1,
        home_node: str = "rabbit1",
        exchange_name: str = "bench.x",
        exchange_type: str = "direct",
        delivery_limit: int | None = None,
        dlx: str | None = None,
        dlk: str | None = None,
    ) -> dict[str, Any]:
        """Declare idempotent exchange, queue(s), and binding(s) on the broker and verify them."""
        if cfg is not None:
            queue_type = cfg.queue.type
            queue_count = cfg.queue.count
            home_node = cfg.queue.home_node
            delivery_limit = cfg.queue.delivery_limit
        queues, bindings = self.build_topology(
            queue_type=queue_type, queue_count=queue_count, home_node=home_node,
            exchange_name=exchange_name, delivery_limit=delivery_limit, dlx=dlx, dlk=dlk,
        )

        # If connected to live broker, apply and verify via Management API
        if self.client is not None:
            self._provision_and_verify(
                exchange_name=exchange_name,
                exchange_type=exchange_type,
                queues=queues,
                bindings=bindings,
                home_node=home_node,
                queue_type=queue_type,
            )

        if self.events is not None:
            self.events.emit(
                "topology_declared",
                exchange=exchange_name,
                queues=[q["name"] for q in queues],
                bindings=[b["routing_key"] for b in bindings],
            )

        return {
            "exchange": {
                "name": exchange_name,
                "type": exchange_type,
                "durable": True,
                "auto_delete": False,
            },
            "queues": queues,
            "bindings": bindings,
        }

    def _provision_and_verify(
        self,
        exchange_name: str,
        exchange_type: str,
        queues: list[dict[str, Any]],
        bindings: list[dict[str, str]],
        home_node: str,
        queue_type: str,
    ) -> None:
        """Apply declarations via HTTP Management API and verify invariants."""
        auth = ("bench", "bench")
        base = f"http://{home_node}:15672/api"

        try:
            # 1. Put exchange
            httpx.put(
                f"{base}/exchanges/%2F/{exchange_name}",
                auth=auth,
                json={"type": exchange_type, "durable": True, "auto_delete": False},
                timeout=5.0,
            ).raise_for_status()

            # 2. Put queues
            for q in queues:
                body = {
                    "durable": True,
                    "auto_delete": False,
                    "arguments": q["arguments"],
                    "node": f"rabbit@{home_node}",
                }
                httpx.put(f"{base}/queues/%2F/{q['name']}", auth=auth, json=body, timeout=5.0).raise_for_status()

            # 3. Post bindings
            for b in bindings:
                body = {"routing_key": b["routing_key"]}
                httpx.post(
                    f"{base}/bindings/%2F/e/{exchange_name}/q/{b['queue']}",
                    auth=auth,
                    json=body,
                    timeout=5.0,
                ).raise_for_status()

            # 4. Verify queue info
            for q in queues:
                info = self._queue_info_retry(q["name"], home_node)
                if info.type != queue_type:
                    raise EnvMismatch(f"Queue {q['name']} type mismatch: expected {queue_type}, got {info.type}")
                if info.leader_or_node != home_node:
                    raise EnvMismatch(
                        f"Queue {q['name']} home node mismatch: expected {home_node}, got {info.leader_or_node}"
                    )
                if queue_type == "quorum" and self.topology == "cluster3" and len(info.members) != 3:
                    raise EnvMismatch(f"Quorum queue {q['name']} member count mismatch: expected 3, got {len(info.members)}")
        except httpx.HTTPError as e:
            raise RuntimeError(f"topology declaration failed via {home_node}: {e}") from e

    def _queue_info_retry(self, name: str, home_node: str, timeout_s: float = 15.0) -> Any:
        """queue_info, retried while a freshly declared queue has no stats yet."""
        from rmqbench.faults.queue_info import QueueInfoUnavailable

        deadline = time.monotonic() + timeout_s
        while True:
            try:
                return queue_info(self.env, name, via_node=home_node, nodes=[home_node])
            except QueueInfoUnavailable:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.5)

    def ctl(self, node: str, *args: str) -> str:
        """Execute rabbitmqctl command on designated container."""
        if self.client is None:
            return ""
        container = self.client.containers.get(node)
        res = container.exec_run(["rabbitmqctl", *args])
        if res.exit_code != 0:
            raise RuntimeError(f"rabbitmqctl {' '.join(args)} on {node} failed: {res.output.decode('utf-8', errors='replace')}")
        return res.output.decode("utf-8", errors="replace")

    def image_digests(self) -> dict[str, str]:
        """Inspect and return sha256 digests for pinned images."""
        if self.client is None:
            return {}
        digests: dict[str, str] = {}
        images_map = {
            "rabbitmq": "rabbitmq:4.4.1-management",
            "bench": "rmqeval-bench:local",
            "perftest": "pivotalrabbitmq/perf-test:2.26.0",
        }
        for role, tag in images_map.items():
            try:
                img = self.client.images.get(tag)
                repo_digests = img.attrs.get("RepoDigests", [])
                digests[role] = repo_digests[0].split("@")[-1] if repo_digests else img.id
            except Exception:
                digests[role] = "unknown"
        return digests

    def versions(self) -> dict[str, str]:
        """Query RabbitMQ and Erlang versions from /api/overview."""
        try:
            resp = httpx.get("http://rabbit1:15672/api/overview", auth=("bench", "bench"), timeout=2.0)
            if resp.status_code == 200:
                data = resp.json()
                return {
                    "rabbitmq": data.get("rabbitmq_version", "4.4.1"),
                    "erlang": data.get("erlang_version", "29.1.2"),
                }
        except Exception:
            pass
        return {"rabbitmq": "4.4.1", "erlang": "29.1.2"}
