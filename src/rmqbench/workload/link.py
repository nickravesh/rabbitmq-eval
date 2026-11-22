"""AMQP link manager with raw reconnection loop (250ms retry) without connect_robust."""

from __future__ import annotations

import asyncio
import logging
import urllib.parse
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    import aio_pika
    import aio_pika.abc

    from rmqbench.collect.events import EventLog

try:
    import aio_pika
    import aio_pika.abc
except ImportError:
    aio_pika = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)


class AmqpLink:
    """Explicit AMQP connection manager with fixed 250ms retry and 5s heartbeat."""

    def __init__(
        self,
        role: str = "producer",
        endpoints: list[tuple[str, int]] | None = None,
        user: str = "bench",
        password: str = "bench",
        heartbeat_s: int = 5,
        retry_interval_s: float = 0.25,
        events: EventLog | None = None,
        *,
        amqp_url: str | None = None,
    ) -> None:
        if isinstance(role, str) and role.startswith("amqp://"):
            amqp_url = role
            role = "producer"

        self.role = role
        self.user = user
        self.password = password
        self.heartbeat_s = heartbeat_s
        self.retry_interval_s = retry_interval_s
        self.events = events

        if endpoints is not None and len(endpoints) > 0:
            self.endpoints = list(endpoints)
        elif amqp_url is not None:
            parsed = urllib.parse.urlparse(amqp_url)
            host = parsed.hostname or "rabbit1"
            port = parsed.port or 5672
            self.endpoints = [(host, port)]
            if parsed.username:
                self.user = parsed.username
            if parsed.password:
                self.password = parsed.password
        else:
            self.endpoints = [("rabbit1", 5672)]

        pref_host, pref_port = self.endpoints[0]
        self.amqp_url = (
            f"amqp://{self.user}:{self.password}@{pref_host}:{pref_port}/"
            f"?heartbeat={self.heartbeat_s}"
        )

        self.connection: aio_pika.abc.AbstractConnection | None = None
        self.channel: Any = None
        self.reconnect_count: int = 0
        self._state: Literal["UP", "DOWN"] = "DOWN"
        self._endpoint_idx: int = 0
        self._connected_once: bool = False

    @property
    def state(self) -> Literal["UP", "DOWN"]:
        """Connection state ('UP' or 'DOWN')."""
        if self.connection is not None and getattr(self.connection, "is_closed", False):
            self._state = "DOWN"
        return self._state

    @property
    def is_connected(self) -> bool:
        """Boolean connection status."""
        return self.state == "UP"

    @is_connected.setter
    def is_connected(self, value: bool) -> None:
        self._state = "UP" if value else "DOWN"

    async def connect_forever(
        self,
        on_up: Callable[[aio_pika.abc.AbstractConnection], Awaitable[None]],
        stop: asyncio.Event,
    ) -> None:
        """Reconnection loop with raw aio_pika.connect and round-robin endpoints."""
        if aio_pika is None:
            raise RuntimeError("aio_pika is not installed")

        while not stop.is_set():
            endpoint = self.endpoints[self._endpoint_idx]
            self._endpoint_idx = (self._endpoint_idx + 1) % len(self.endpoints)
            host, port = endpoint
            url = f"amqp://{self.user}:{self.password}@{host}:{port}/?heartbeat={self.heartbeat_s}"

            connection = None
            try:
                connection = await asyncio.wait_for(
                    aio_pika.connect(url, timeout=2.0),
                    timeout=2.0,
                )
            except Exception as e:  # noqa: BLE001
                logger.debug("AmqpLink connect to %s:%s failed: %s", host, port, e)
                if stop.is_set():
                    break
                await asyncio.sleep(self.retry_interval_s)
                continue

            self.connection = connection
            self._state = "UP"

            closed_event = asyncio.Event()

            def _on_close(*args: Any, ev: asyncio.Event = closed_event, **kwargs: Any) -> None:
                self._state = "DOWN"
                if not ev.is_set():
                    ev.set()

            connection.close_callbacks.add(_on_close)

            try:
                await on_up(connection)
            except Exception as e:  # noqa: BLE001
                logger.warning("on_up callback failed: %s", e)
                self._state = "DOWN"
                try:
                    await connection.close()
                except Exception:  # noqa: BLE001, S110
                    pass
                if stop.is_set():
                    break
                await asyncio.sleep(self.retry_interval_s)
                continue

            if self._connected_once:
                self.reconnect_count += 1
                if self.events is not None:
                    self.events.emit("connection_restored", host=host, port=port)
            else:
                self._connected_once = True

            # Wait until connection drops or stop requested
            stop_task = asyncio.create_task(stop.wait())
            closed_task = asyncio.create_task(closed_event.wait())
            _done, pending = await asyncio.wait(
                [stop_task, closed_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for t in pending:
                t.cancel()

            self._state = "DOWN"

            if stop.is_set():
                try:
                    await connection.close()
                except Exception:  # noqa: BLE001, S110
                    pass
                break

            # Unexpected disconnect
            if self.events is not None:
                self.events.emit("connection_lost", host=host, port=port)

            await asyncio.sleep(self.retry_interval_s)
