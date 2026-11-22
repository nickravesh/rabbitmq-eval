"""Programmatic container and process fault injection using Docker SDK."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import time
from typing import Any, Callable

from rmqbench.collect.events import EventLog
from rmqbench.faults.queue_info import queue_info
from rmqbench.faults.toxiproxy import ToxiproxyClient
from rmqbench.spec import FaultStep, RunConfig
from rmqbench.targets import TargetResolver


@dataclass
class StepResult:
    """Execution outcome of a single fault injection step."""

    action: str
    target: str
    status: str
    t_before_ns: int
    t_after_ns: int
    ok: bool
    at_s: float = 0.0
    duration_s: float | None = None
    detail: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    def __getitem__(self, item: str) -> Any:
        return getattr(self, item)

    def get(self, item: str, default: Any = None) -> Any:
        return getattr(self, item, default)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class FaultInjector:
    """Executes container lifecycle, network, disk alarm, and worker crash actions."""

    def __init__(
        self,
        env: Any = None,
        docker_client: Any = None,
        events: EventLog | None = None,
        benv: Any = None,
        toxiproxy: ToxiproxyClient | None = None,
        control: Any = None,
        spawn_consumer: Callable[[int], None] | None = None,
    ) -> None:
        self.env = env
        self.client = docker_client
        self.events = events
        self.benv = benv
        self.toxiproxy = toxiproxy
        self.control = control
        self.spawn_consumer = spawn_consumer
        self.resolver = TargetResolver(queue_info_fn=lambda **kwargs: queue_info(env, **kwargs))

    def resolve_target(
        self,
        target: str,
        cfg: RunConfig | None = None,
        home_node: str = "rabbit1",
        leader_node: str | None = None,
    ) -> str:
        """Resolve symbolic targets to concrete container or process targets."""
        return self.resolver.resolve(
            target=target,
            cfg=cfg,
            home_node=home_node,
            leader_node=leader_node,
        )

    def execute_step(
        self,
        step: FaultStep,
        run_config: RunConfig | None = None,
        home_node: str = "rabbit1",
        leader_node: str | None = None,
    ) -> StepResult:
        """Dispatch and execute a fault step with timing and event logging."""
        resolved = self.resolve_target(
            step.target,
            cfg=run_config,
            home_node=home_node,
            leader_node=leader_node,
        )
        action = step.action.lower()
        t_before_ns = time.monotonic_ns()
        ok = True
        error_msg: str | None = None
        detail: dict[str, Any] = {}

        try:
            if self.client is not None:
                if action == "kill":
                    container = self.client.containers.get(resolved)
                    container.kill(signal="SIGKILL")
                elif action == "stop":
                    container = self.client.containers.get(resolved)
                    container.stop(timeout=int(step.duration_s or 60))
                elif action == "start":
                    container = self.client.containers.get(resolved)
                    container.start()
                elif action == "pause":
                    container = self.client.containers.get(resolved)
                    container.pause()
                elif action == "unpause":
                    container = self.client.containers.get(resolved)
                    container.unpause()
                elif action == "network_disconnect":
                    net_name = self.env.network if self.env and hasattr(self.env, "network") else "rmqeval_default"
                    net = self.client.networks.get(net_name)
                    net.disconnect(resolved)
                elif action == "network_connect":
                    net_name = self.env.network if self.env and hasattr(self.env, "network") else "rmqeval_default"
                    net = self.client.networks.get(net_name)
                    net.connect(resolved, aliases=[resolved])

            # Disk alarm actions via rabbitmqctl
            if action in ("disk_alarm", "set_disk_free_limit"):
                limit = (
                    getattr(step, "limit_bytes", None)
                    or getattr(step, "value", None)
                    or getattr(step, "limit", None)
                    or "50MB"
                )
                if self.benv is not None and hasattr(self.benv, "ctl"):
                    self.benv.ctl(resolved, "set_disk_free_limit", str(limit))
                detail["limit"] = limit

            # Consumer process crash actions
            elif action == "kill_consumer":
                idx = int(resolved.split(":")[1]) if ":" in resolved else 0
                if self.control is not None and hasattr(self.control, "request_crash"):
                    self.control.request_crash(idx)
                detail["consumer_idx"] = idx

            elif action == "start_consumer":
                idx = int(resolved.split(":")[1]) if ":" in resolved else 0
                if self.spawn_consumer is not None:
                    self.spawn_consumer(idx)
                detail["consumer_idx"] = idx

            # Toxiproxy actions
            elif action in ("toxic_add", "network_delay", "network_loss", "bandwidth_limit"):
                if self.toxiproxy is not None:
                    # apply toxic to proxy
                    if action == "network_delay":
                        lat = getattr(step, "latency_ms", 100) or 100
                        self.toxiproxy.add_toxic(
                            resolved,
                            name=f"latency_{resolved}",
                            type="latency",
                            attributes={"latency": lat},
                        )
                    elif action == "network_loss":
                        tox = getattr(step, "toxicity", 1.0) or 1.0
                        self.toxiproxy.add_toxic(
                            resolved,
                            name=f"loss_{resolved}",
                            type="loss",
                            toxicity=tox,
                        )

            elif action == "toxic_remove":
                if self.toxiproxy is not None:
                    self.toxiproxy.remove_toxic(resolved, name=f"latency_{resolved}")
                    self.toxiproxy.remove_toxic(resolved, name=f"loss_{resolved}")

        except Exception as e:
            ok = False
            error_msg = str(e)

        t_after_ns = time.monotonic_ns()

        if self.events is not None:
            self.events.emit(
                "fault_step",
                action=action,
                target=resolved,
                t_before_ns=t_before_ns,
                t_after_ns=t_after_ns,
                ok=ok,
                error=error_msg,
            )

        return StepResult(
            action=action,
            target=resolved,
            status="dispatched" if ok else "error",
            t_before_ns=t_before_ns,
            t_after_ns=t_after_ns,
            ok=ok,
            at_s=step.at_s,
            duration_s=step.duration_s,
            detail=detail,
            error=error_msg,
        )

    def execute(self, step: FaultStep, cfg: RunConfig) -> StepResult:
        """Alias conforming to §2.6 interface specification."""
        return self.execute_step(step, run_config=cfg)
