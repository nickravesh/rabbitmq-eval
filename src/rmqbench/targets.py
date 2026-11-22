"""Dynamic target resolution for fault injection and worker targeting."""

from __future__ import annotations

from typing import Any, Callable
from rmqbench.spec import RunConfig


class TargetResolver:
    """Resolves symbolic targets ('home', 'leader', 'node:<name>', 'consumer:<idx>')."""

    def __init__(self, queue_info_fn: Callable[..., Any] | None = None) -> None:
        self.queue_info_fn = queue_info_fn
        self._cached_leader: str | None = None

    def reset_cache(self) -> None:
        """Clear cached leader target for a new run."""
        self._cached_leader = None

    def resolve(
        self,
        target: str,
        cfg: RunConfig | None = None,
        home_node: str = "rabbit1",
        leader_node: str | None = None,
        queue_name: str = "bench.q.0",
    ) -> str:
        """Resolve symbolic target identifiers to concrete container or worker identifiers."""
        t = target.strip()

        # 1. Target "home"
        if t == "home":
            if cfg is not None and hasattr(cfg, "queue") and cfg.queue.home_node:
                return cfg.queue.home_node
            return home_node

        # 2. Target "leader" (cached per run)
        if t == "leader":
            if leader_node is not None:
                return leader_node
            if self._cached_leader is not None:
                return self._cached_leader

            resolved_leader = self._lookup_leader(home_node=home_node, queue_name=queue_name)
            self._cached_leader = resolved_leader
            return resolved_leader

        # 3. Target "node:<name>"
        if t.startswith("node:"):
            return t.split(":", 1)[1]

        # 4. Target "consumer:<idx>"
        if t.startswith("consumer:"):
            return t

        # 5. Bare node name or literal container target
        return t

    def _lookup_leader(self, home_node: str, queue_name: str) -> str:
        """Query Management API for queue leader and strip Erlang prefix."""
        if self.queue_info_fn is not None:
            try:
                info = self.queue_info_fn(queue=queue_name, via_node=home_node)
                if hasattr(info, "leader_or_node") and info.leader_or_node:
                    return info.leader_or_node
            except Exception:
                pass
        return home_node


def resolve_target(
    target: str,
    cfg: RunConfig | None = None,
    home_node: str = "rabbit1",
    leader_node: str | None = None,
) -> str:
    """Convenience function for stateless or direct target resolution."""
    return TargetResolver().resolve(
        target=target,
        cfg=cfg,
        home_node=home_node,
        leader_node=leader_node,
    )
