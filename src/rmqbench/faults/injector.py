"""Programmatic container fault injection using Docker SDK."""

from __future__ import annotations

import time
from typing import Any
from rmqbench.spec import FaultStep


class FaultInjector:
    """Executes container lifecycle actions (kill, pause, disconnect, etc.)."""

    def __init__(self, docker_client: Any = None) -> None:
        self.client = docker_client

    def resolve_target(
        self,
        target: str,
        home_node: str = "rabbit1",
        leader_node: str = "rabbit1",
    ) -> str:
        """Resolve symbolic target identifiers to concrete container or node names."""
        t = target.strip()
        if t == "home":
            return home_node
        if t == "leader":
            return leader_node
        if t.startswith("node:"):
            return t.split(":", 1)[1]
        if t.startswith("consumer:"):
            return t
        return t

    def execute_step(
        self,
        step: FaultStep,
        run_config: Any = None,
        home_node: str = "rabbit1",
        leader_node: str = "rabbit1",
    ) -> dict[str, Any]:
        """Dispatch and execute a fault step."""
        resolved = self.resolve_target(
            step.target,
            home_node=home_node,
            leader_node=leader_node,
        )
        action = step.action.lower()

        # If Docker client is provided, execute real container commands
        if self.client is not None:
            try:
                container = self.client.containers.get(resolved)
                if action == "kill":
                    container.kill()
                elif action == "stop":
                    container.stop(timeout=step.duration_s or 10)
                elif action == "start":
                    container.start()
                elif action == "pause":
                    container.pause()
                elif action == "unpause":
                    container.unpause()
            except Exception as e:
                return {
                    "action": action,
                    "target": resolved,
                    "status": "error",
                    "error": str(e),
                    "t_ns": time.monotonic_ns(),
                }

        return {
            "action": action,
            "target": resolved,
            "status": "dispatched",
            "at_s": step.at_s,
            "duration_s": step.duration_s,
            "t_ns": time.monotonic_ns(),
        }
