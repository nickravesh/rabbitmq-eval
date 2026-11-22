"""AMQP link manager with raw reconnection loop (250ms retry) without connect_robust."""

from __future__ import annotations

from typing import Any


class AmqpLink:
    """Explicit AMQP connection manager with fixed 250ms retry and 5s heartbeat."""

    def __init__(
        self,
        amqp_url: str = "amqp://bench:bench@rabbit1:5672/",
        retry_interval_s: float = 0.25,
        heartbeat_s: int = 5,
    ) -> None:
        self.amqp_url = amqp_url
        self.retry_interval_s = retry_interval_s
        self.heartbeat_s = heartbeat_s
        self.connection: Any = None
        self.channel: Any = None
        self.reconnect_count: int = 0
        self.is_connected: bool = False
