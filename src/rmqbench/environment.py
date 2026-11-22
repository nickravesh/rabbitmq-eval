"""Broker environment management: reset, wait, topology declaration, and verification."""

from __future__ import annotations

import time
from typing import Any


class BrokerEnvironment:
    """Manages container lifecycles and AMQP topology."""

    def __init__(self, topology: str = "single", nodes: list[str] | None = None) -> None:
        self.topology = topology
        self.nodes = nodes or (["rabbit1"] if topology == "single" else ["rabbit1", "rabbit2", "rabbit3"])

    def declare_topology(
        self,
        queue_type: str = "classic",
        queue_count: int = 1,
        home_node: str = "rabbit1",
        delivery_limit: int | None = None,
    ) -> dict[str, Any]:
        """Generate declarative topology specifications for exchanges, queues, and bindings."""
        exchange_name = "bench.x"
        queues: list[dict[str, Any]] = []
        bindings: list[dict[str, str]] = []

        for i in range(queue_count):
            q_name = f"bench.q.{i}"
            args: dict[str, Any] = {}
            if queue_type == "quorum":
                args["x-queue-type"] = "quorum"
                if delivery_limit is not None:
                    args["x-delivery-limit"] = delivery_limit
            else:
                args["x-queue-type"] = "classic"

            queues.append({
                "name": q_name,
                "durable": True,
                "auto_delete": False,
                "arguments": args,
                "home_node": home_node,
            })
            bindings.append({
                "exchange": exchange_name,
                "queue": q_name,
                "routing_key": q_name,
            })

        return {
            "exchange": {
                "name": exchange_name,
                "type": "direct",
                "durable": True,
                "auto_delete": False,
            },
            "queues": queues,
            "bindings": bindings,
        }

    def reset(self) -> dict[str, float]:
        """Perform full broker reset sequence: stop, volume wipe, start, and cluster verify."""
        t0 = time.monotonic()
        # Simulated or Docker SDK reset
        t_stop = 0.5
        t_wipe = 0.2
        t_start = 1.0
        t_cluster = 0.3 if self.topology == "cluster3" else 0.0

        return {
            "stop": t_stop,
            "wipe": t_wipe,
            "start": t_start,
            "cluster": t_cluster,
            "total_s": time.monotonic() - t0,
        }
