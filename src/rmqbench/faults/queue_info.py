"""Queue metadata lookup: type, leader node, and member list."""

from __future__ import annotations

from dataclasses import dataclass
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


def queue_info(env: Any = None, queue: str = "bench.q.0", via_node: str | None = None) -> QueueInfo:
    """Retrieve queue topology and leader information via RabbitMQ Management API."""
    node = via_node or "rabbit1"
    url = f"http://{node}:15672/api/queues/%2F/{queue}"
    user = env.amqp_user if env and hasattr(env, "amqp_user") else "bench"
    password = env.amqp_pass if env and hasattr(env, "amqp_pass") else "bench"

    try:
        resp = httpx.get(url, auth=(user, password), timeout=3.0)
        if resp.status_code == 200:
            data = resp.json()
            q_type = data.get("type", "classic")
            if q_type == "quorum":
                raw_leader = data.get("leader", "")
                leader = raw_leader.split("@")[-1] if "@" in raw_leader else raw_leader
                members = [m.split("@")[-1] for m in data.get("members", [])]
                online = [m.split("@")[-1] for m in data.get("online", [])]
                leader_or_node = leader or node
            else:
                raw_node = data.get("node", "")
                node_name = raw_node.split("@")[-1] if "@" in raw_node else raw_node
                leader_or_node = node_name or node
                members = [leader_or_node]
                online = [leader_or_node]

            return QueueInfo(
                name=queue,
                type=q_type,
                leader_or_node=leader_or_node,
                members=members,
                online=online,
                messages_ready=int(data.get("messages_ready", 0)),
                messages_unacked=int(data.get("messages_unacknowledged", 0)),
            )
    except Exception:
        pass

    # Fallback default if Management API call fails or node is unreachable
    return QueueInfo(
        name=queue,
        type="classic",
        leader_or_node=node,
        members=[node],
        online=[node],
        messages_ready=0,
        messages_unacked=0,
    )


get_queue_info = queue_info
