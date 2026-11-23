"""Producer worker process executing publisher-confirm flows."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from pathlib import Path

import aio_pika
from aio_pika.exceptions import DeliveryError, PublishError

from rmqbench.collect.events import EventLog
from rmqbench.workload.codec import encode, make_padding, run_tag_of
from rmqbench.workload.control import WorkerControl
from rmqbench.workload.link import AmqpLink
from rmqbench.workload.logs import (
    OUTCOME_ACKED,
    OUTCOME_NACKED,
    OUTCOME_RETURNED,
    OUTCOME_UNCONFIRMED,
    OUTCOME_UNKNOWN,
    PublishLog,
)
from rmqbench.workload.pacing import Pacer, RateProfile
from rmqbench.workload.stats import WorkerStats

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProducerConfig:
    """Producer worker configuration."""

    run_id: str
    producer_id: int
    endpoints: list[tuple[str, int]]
    queue_names: list[str]
    profile: RateProfile
    size_bytes: int
    padding_seed: int
    confirms: bool
    persistent: bool
    max_inflight: int
    confirm_timeout_s: float
    heartbeat_s: int
    out_dir: Path | str
    user: str = "bench"
    password: str = "bench"
    exchange_name: str = "bench.x"


async def producer_main(cfg: ProducerConfig, ctl: WorkerControl) -> None:
    """Main asynchronous producer workload loop."""
    out_dir = Path(cfg.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    events = EventLog(out_dir / f"events-producer{cfg.producer_id}.jsonl", src=f"producer:{cfg.producer_id}")
    publish_log = PublishLog()
    stats = WorkerStats(role="producer", idx=cfg.producer_id, out_path=out_dir)
    stats.start()

    padding = make_padding(cfg.size_bytes, cfg.padding_seed)
    run_tag = run_tag_of(cfg.run_id)
    delivery_mode = (
        aio_pika.DeliveryMode.PERSISTENT if cfg.persistent else aio_pika.DeliveryMode.NOT_PERSISTENT
    )

    sem = asyncio.Semaphore(cfg.max_inflight) if cfg.confirms else None
    active_tasks: set[asyncio.Task[None]] = set()

    current_channel: aio_pika.abc.AbstractChannel | None = None
    current_exchange: aio_pika.abc.AbstractExchange | None = None
    channel_ready = asyncio.Event()
    link_stop = asyncio.Event()

    # Preferred node first, the rest is the failover order (§4.1 client_nodes, §9 #10): every
    # worker of a role uses the same list, so F3 never kills a client's own node.
    endpoints = list(cfg.endpoints)

    async def on_up(connection: aio_pika.abc.AbstractConnection) -> None:
        nonlocal current_channel, current_exchange
        try:
            current_channel = await connection.channel(
                publisher_confirms=cfg.confirms,
                on_return_raises=cfg.confirms,
            )
            current_exchange = await current_channel.get_exchange(cfg.exchange_name, ensure=False)
            channel_ready.set()
        except Exception as e:  # noqa: BLE001
            logger.warning("Producer %d channel init error: %s", cfg.producer_id, e)
            channel_ready.clear()

    link = AmqpLink(
        role="producer",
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
        logger.error("Producer %d timed out waiting for channel ready", cfg.producer_id)
        link_stop.set()
        await link_task
        await stats.stop()
        return

    # Signal worker readiness
    events.emit("worker_ready", role="producer", worker_id=cfg.producer_id)
    if hasattr(ctl, "set_worker_ready"):
        ctl.set_worker_ready("producer", cfg.producer_id)
    elif hasattr(ctl, "set_ready"):
        ctl.set_ready()

    # Wait for t_start_ns from orchestrator
    while True:
        t_start_val = ctl.t_start_ns.value if hasattr(ctl.t_start_ns, "value") else ctl.t_start_ns
        if t_start_val > 0:
            break
        await asyncio.sleep(0.005)

    t_start_ns = t_start_val
    now_ns = time.monotonic_ns()
    if t_start_ns > now_ns:
        await asyncio.sleep((t_start_ns - now_ns) / 1e9)

    pacer = Pacer(cfg.profile, t_zero_ns=t_start_ns)
    seq = 0
    was_down = False
    target_queue = cfg.queue_names[cfg.producer_id % len(cfg.queue_names)]

    async def _publish_one(
        seq_num: int,
        t_int_ns: int,
        t_snd_ns: int,
        routing_key: str,
        body_bytes: bytes,
    ) -> None:
        outcome = OUTCOME_UNKNOWN
        t_confirm = 0
        try:
            exch = current_exchange
            if exch is None or link.state == "DOWN":
                outcome = OUTCOME_UNKNOWN
            else:
                msg = aio_pika.Message(body=body_bytes, delivery_mode=delivery_mode)
                if cfg.confirms:
                    await exch.publish(
                        msg,
                        routing_key=routing_key,
                        mandatory=True,
                        timeout=cfg.confirm_timeout_s,
                    )
                    outcome = OUTCOME_ACKED
                    t_confirm = time.monotonic_ns()
                else:
                    await exch.publish(msg, routing_key=routing_key, mandatory=True)
                    outcome = OUTCOME_UNCONFIRMED
                    t_confirm = 0
        except PublishError:
            outcome = OUTCOME_RETURNED
            t_confirm = 0
        except DeliveryError:
            outcome = OUTCOME_NACKED
            t_confirm = time.monotonic_ns()
        except BaseException:  # noqa: BLE001
            outcome = OUTCOME_UNKNOWN
            t_confirm = 0
        finally:
            if sem is not None:
                sem.release()
            publish_log.append(
                seq=seq_num,
                producer_id=cfg.producer_id,
                t_intended_ns=t_int_ns,
                t_send_ns=t_snd_ns,
                t_confirm_ns=t_confirm,
                outcome=outcome,
            )
            if outcome == OUTCOME_ACKED:
                stats.acked += 1
            elif outcome == OUTCOME_NACKED:
                stats.nacked += 1
            elif outcome == OUTCOME_UNKNOWN:
                stats.unknown += 1

    while True:
        now_ns = time.monotonic_ns()
        stop_at = (
            ctl.producers_stop_at_ns.value
            if hasattr(ctl.producers_stop_at_ns, "value")
            else ctl.producers_stop_at_ns
        )
        if stop_at > 0 and now_ns >= stop_at:
            break
        if ctl.stop_event.is_set():
            break

        if link.state == "DOWN" or not channel_ready.is_set():
            was_down = True
            stats.link_state = "DOWN"
            await asyncio.sleep(0.01)
            continue

        if was_down:
            pacer.skip_to(now_ns)
            was_down = False
            stats.skipped_slots = pacer.skipped_slots

        stats.link_state = "UP"
        stats.inflight = len(active_tasks)

        due_slots = pacer.due(now_ns)
        if not due_slots:
            next_wakeup = pacer.next_wakeup_ns()
            if next_wakeup > now_ns:
                sleep_s = (next_wakeup - now_ns) / 1e9
                await asyncio.sleep(min(sleep_s, 0.005))
            else:
                await asyncio.sleep(0.0005)
            continue

        for t_intended in due_slots:
            now_ns = time.monotonic_ns()
            stop_at = (
                ctl.producers_stop_at_ns.value
                if hasattr(ctl.producers_stop_at_ns, "value")
                else ctl.producers_stop_at_ns
            )
            if stop_at > 0 and now_ns >= stop_at:
                break
            if ctl.stop_event.is_set():
                break

            blocked_ms = 0.0
            if sem is not None:
                t_sem_start = time.monotonic_ns()
                await sem.acquire()
                t_sem_end = time.monotonic_ns()
                blocked_ms = (t_sem_end - t_sem_start) / 1e6
                stats.blocked_ms += blocked_ms

            seq += 1
            stats.sent = seq
            t_send_ns = time.monotonic_ns()
            pacer_lag_ms = max(0.0, (t_send_ns - t_intended) / 1e6)
            stats.pacer_lag_ms_max = max(stats.pacer_lag_ms_max, pacer_lag_ms)

            body = encode(
                padding=padding,
                run_tag=run_tag,
                producer_id=cfg.producer_id,
                seq=seq,
                t_send_ns=t_send_ns,
                t_intended_ns=t_intended,
            )

            task = asyncio.create_task(
                _publish_one(seq, t_intended, t_send_ns, target_queue, body)
            )
            active_tasks.add(task)
            task.add_done_callback(active_tasks.discard)

    if active_tasks:
        _done, pending = await asyncio.wait(active_tasks, timeout=cfg.confirm_timeout_s)
        if pending:
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    out_parquet = out_dir / f"producer-{cfg.producer_id}.parquet"
    publish_log.flush_parquet(out_parquet)

    await stats.stop()

    link_stop.set()
    await link_task


def run_producer(cfg: ProducerConfig, ctl: WorkerControl) -> None:
    """Multiprocessing target entry point."""
    asyncio.run(producer_main(cfg, ctl))
