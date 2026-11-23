"""Queue metadata lookup: type, leader node, and member list."""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any
import httpx


@dataclass(frozen=True)
class QueueInfo:
    """Runtime status of a declared RabbitMQ queue."""

    name: str
    type: str
    leader_or_node: str
    members: list[str]
    online: list[str]
    messages_ready: int
    messages_unacked: int


class QueueInfoUnavailable(RuntimeError):
    """No node answered the management API query for the queue."""


def queue_info(
    env: Any = None,
    queue: str = "bench.q.0",
    via_node: str | None = None,
    nodes: list[str] | None = None,
    timeout_s: float = 3.0,
) -> QueueInfo:
    """Retrieve queue type, leader/home node, members and depth via the management API.

    Tries ``via_node`` first, then every other node in ``nodes``. Raises
    ``QueueInfoUnavailable`` when no node answers -- an unreachable queue is never
    reported as an empty one.
    """
    order: list[str] = []
    for n in [via_node, *(nodes or [])] or []:
        if n and n not in order:
            order.append(n)
    if not order:
        order = ["rabbit1"]
    user = getattr(env, "amqp_user", "bench") if env is not None else "bench"
    password = getattr(env, "amqp_pass", "bench") if env is not None else "bench"

    last_err: str = "no nodes"
    for node in order:
        url = f"http://{node}:15672/api/queues/%2F/{queue}"
        try:
            resp = httpx.get(url, auth=(user, password), timeout=timeout_s)
        except Exception as e:  # connection refused, DNS failure, timeout
            last_err = f"{node}: {e!r}"
            continue
        if resp.status_code != 200:
            last_err = f"{node}: HTTP {resp.status_code}"
            continue
        data = resp.json()
        ready = data.get("messages_ready")
        unacked = data.get("messages_unacknowledged")
        if ready is None or unacked is None:
            last_err = f"{node}: queue stats not available yet"
            continue
        q_type = data.get("type", "classic")
        if q_type == "quorum":
            leader_or_node = (data.get("leader") or "").split("@")[-1]
            members = [m.split("@")[-1] for m in data.get("members", [])]
            online = [m.split("@")[-1] for m in data.get("online", [])]
        else:
            leader_or_node = (data.get("node") or "").split("@")[-1]
            members = [leader_or_node]
            online = [leader_or_node]
        return QueueInfo(
            name=queue,
            type=q_type,
            leader_or_node=leader_or_node,
            members=members,
            online=online,
            messages_ready=int(ready),
            messages_unacked=int(unacked),
        )
    raise QueueInfoUnavailable(f"queue {queue!r} unavailable via {order}: {last_err}")


get_queue_info = queue_info


_PROM_RE = re.compile(r'^rabbitmq_detailed_queue_(messages_ready|messages_unacked)\{([^}]*)\}\s+(\S+)', re.M)
_QUEUE_LABEL = re.compile(r'queue="([^"]*)"')


def prometheus_depth(node: str, queues: list[str], timeout_s: float = 0.5,
                     client: httpx.Client | None = None) -> dict[str, tuple[float, float]]:
    """(messages_ready, messages_unacked) per queue from the node's Prometheus endpoint.

    Uses `/metrics/detailed?family=queue_coarse_metrics` (only the queue families, small payload).
    Unlike `/api/queues` (5-s sample resolution in the management agent) these counters change every
    `collect_statistics_interval` for classic queues and every `quorum_tick_interval` for quorum
    queues (DEV-010). Queues the node does not report are absent from the result. Raises on HTTP errors.
    """
    url = f"http://{node}:15692/metrics/detailed?vhost=%2F&family=queue_coarse_metrics"
    resp = (client.get(url, timeout=timeout_s) if client is not None else httpx.get(url, timeout=timeout_s))
    resp.raise_for_status()
    want = set(queues)
    found: dict[str, dict[str, float]] = {}
    for metric, labels, value in _PROM_RE.findall(resp.text):
        m = _QUEUE_LABEL.search(labels)
        if m and m.group(1) in want:
            found.setdefault(m.group(1), {})[metric] = float(value)
    return {q: (v["messages_ready"], v["messages_unacked"]) for q, v in found.items()
            if "messages_ready" in v and "messages_unacked" in v}
