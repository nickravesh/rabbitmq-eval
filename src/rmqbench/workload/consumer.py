"""Consumer worker process executing record-first-then-ack flow."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import aio_pika

from rmqbench.collect.events import EventLog
from rmqbench.workload.codec import decode, run_tag_of
from rmqbench.workload.control import WorkerControl
from rmqbench.workload.link import AmqpLink
from rmqbench.workload.logs import DeliveryLog
from rmqbench.workload.stats import WorkerStats

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConsumerConfig:
    """Consumer worker configuration."""

    run_id: str
    consumer_id: int
    part: int
    endpoints: list[tuple[str, int]]
    queue_name: str
    prefetch: int
    ack: Literal["manual", "auto"]
    processing_ms: float
    heartbeat_s: int
    out_dir: Path | str
    user: str = "bench"
    password: str = "bench"


async def consumer_main(cfg: ConsumerConfig, ctl: WorkerControl) -> None:
    """Main asynchronous consumer workload loop."""
    out_dir = Path(cfg.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    events = EventLog(out_dir / f"events-consumer{cfg.consumer_id}.jsonl", src=f"consumer:{cfg.consumer_id}")
    delivery_log = DeliveryLog()
    stats = WorkerStats(role="consumer", idx=cfg.consumer_id, out_path=out_dir)
    stats.start()

    expected_run_tag = run_tag_of(cfg.run_id)
    part_file = out_dir / f"consumer-{cfg.consumer_id}.part{cfg.part}.parquet"

    channel_ready = asyncio.Event()
    link_stop = asyncio.Event()

    # Preferred node first, the rest is the failover order (§4.1 client_nodes, §9 #10): every
    # worker of a role uses the same list, so F3 never kills a client's own node.
    endpoints = list(cfg.endpoints)

    crash_evt = None
    if hasattr(ctl, "crash_events") and cfg.consumer_id < len(ctl.crash_events):
        crash_evt = ctl.crash_events[cfg.consumer_id]
    elif hasattr(ctl, "crash_event"):
        crash_evt = ctl.crash_event

    async def crash_monitor() -> None:
        if crash_evt is None:
            return
        while not link_stop.is_set():
            if crash_evt.is_set():
                delivery_log.flush_parquet(part_file)
                events.emit(
                    "crash_injected",
                    role="consumer",
                    consumer_id=cfg.consumer_id,
                    part=cfg.part,
                )
                os._exit(137)
            await asyncio.sleep(0.02)

    crash_task = asyncio.create_task(crash_monitor())

    async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
        t_recv_ns = time.monotonic_ns()

        try:
            header = decode(message.body)
            foreign = header.run_tag != expected_run_tag
        except ValueError:
            foreign = True
        if foreign:
            # Rejected message: counted as `unexpected` (§2.4 step 2, §5.3) and
            # acked so it cannot block the drain.
            _count_unexpected(ctl, cfg.consumer_id)
            if cfg.ack == "manual":
                try:
                    await message.ack()
                except Exception:
                    pass
            return

        _mark_recv(ctl, t_recv_ns)

        # RECORD FIRST!
        delivery_log.append(
            consumer_id=cfg.consumer_id,
            producer_id=header.producer_id,
            seq=header.seq,
            t_send_ns=header.t_send_ns,
            t_recv_ns=t_recv_ns,
            redelivered=bool(message.redelivered),
        )
        stats.delivered += 1
        stats.record_delivery((t_recv_ns - header.t_send_ns) / 1e6, bool(message.redelivered))

        # Processing sleep
        if cfg.processing_ms > 0 and not ctl.drain_event.is_set():
            await asyncio.sleep(cfg.processing_ms / 1000.0)

        # ACK SECOND!
        if cfg.ack == "manual":
            try:
                await message.ack()
            except (
                aio_pika.exceptions.ChannelInvalidStateError,
                aio_pika.exceptions.ConnectionClosed,
                aio_pika.exceptions.AMQPError,
            ):
                stats.ack_failed += 1
            except Exception:  # noqa: BLE001
                stats.ack_failed += 1

    current: dict[str, Any] = {"channel": None, "resub": None}

    async def subscribe(connection: aio_pika.abc.AbstractConnection) -> None:
        """Open a channel and start consuming; a broker basic.cancel triggers a re-subscribe."""
        channel = await connection.channel()
        current["channel"] = channel
        await channel.set_qos(prefetch_count=cfg.prefetch)
        underlay = await channel.get_underlay_channel()
        underlay.on_consumer_cancel_callbacks.add(
            lambda _frame, c=connection: on_broker_cancel(c))
        queue = await channel.get_queue(cfg.queue_name, ensure=False)
        await queue.consume(on_message, no_ack=cfg.ack == "auto")

    def on_broker_cancel(connection: aio_pika.abc.AbstractConnection) -> None:
        # The queue's node went down (classic queue in a cluster) while our own connection stayed
        # up: the consumer is gone but no reconnect will happen. Re-subscribe until the queue is
        # back, as a real client must (DEV-015).
        events.emit("consumer_cancelled", queue=cfg.queue_name)
        stats.link_state = "DOWN"
        task = current.get("resub")
        if task is None or task.done():
            current["resub"] = asyncio.create_task(resubscribe(connection))

    async def resubscribe(connection: aio_pika.abc.AbstractConnection) -> None:
        attempts = 0
        while not link_stop.is_set() and not connection.is_closed:
            attempts += 1
            old = current.get("channel")
            if old is not None and not old.is_closed:
                try:
                    await old.close()
                except Exception:  # noqa: BLE001
                    pass
            try:
                await subscribe(connection)
                events.emit("consumer_resubscribed", queue=cfg.queue_name, attempts=attempts)
                stats.link_state = "UP"
                return
            except Exception:  # noqa: BLE001  (queue unavailable: 404 closes the channel)
                await asyncio.sleep(0.25)

    async def on_up(connection: aio_pika.abc.AbstractConnection) -> None:
        try:
            await subscribe(connection)
            channel_ready.set()
            stats.link_state = "UP"
        except Exception as e:  # noqa: BLE001
            logger.warning("Consumer %d channel init error: %s", cfg.consumer_id, e)
            channel_ready.clear()
            stats.link_state = "DOWN"

    link = AmqpLink(
        role="consumer",
        endpoints=endpoints,
        user=cfg.user,
        password=cfg.password,
        heartbeat_s=cfg.heartbeat_s,
        retry_interval_s=0.25,
        events=events,
    )
    link_task = asyncio.create_task(link.connect_forever(on_up=on_up, stop=link_stop))

    try:
        await asyncio.wait_for(channel_ready.wait(), timeout=30.0)
    except TimeoutError:
        logger.error("Consumer %d timed out waiting for channel ready", cfg.consumer_id)
        link_stop.set()
        await link_task
        await stats.stop()
        return

    # Signal worker readiness
    events.emit("worker_ready", role="consumer", worker_id=cfg.consumer_id)
    if hasattr(ctl, "set_worker_ready"):
        ctl.set_worker_ready("consumer", cfg.consumer_id)
    elif hasattr(ctl, "set_ready"):
        ctl.set_ready()

    # Wait for orchestrator stop_event
    while not ctl.stop_event.is_set():
        await asyncio.sleep(0.02)

    # Clean shutdown
    delivery_log.flush_parquet(part_file)
    await stats.stop()

    link_stop.set()
    crash_task.cancel()
    await link_task


def run_consumer(cfg: ConsumerConfig, ctl: WorkerControl) -> None:
    """Multiprocessing target entry point."""
    asyncio.run(consumer_main(cfg, ctl))


def _count_unexpected(ctl: Any, consumer_id: int) -> None:
    arr = getattr(ctl, "unexpected", None)
    if arr is not None and consumer_id < len(arr):
        with arr.get_lock():
            arr[consumer_id] += 1


def _mark_recv(ctl: Any, t_recv_ns: int) -> None:
    v = getattr(ctl, "last_recv_ns", None)
    if v is not None and t_recv_ns > v.value:
        v.value = t_recv_ns
