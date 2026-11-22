"""Phase 1 throw-away driver verifying core harness acceptance criteria (§8 Phase 1).

Executes:
1. Baseline Run: 1 producer + 1 consumer, 10s @ 500 msg/s, publisher confirms, classic & quorum queues.
   Asserts sent == acked == delivered_distinct, duplicates == 0.
2. Broker Kill Run: docker kill rabbit1 mid-run -> link drops, resumes, skipped_slots > 0.
3. Consumer Crash Run: crash_event -> part0 flushed, replacement part1 spawned, redeliveries observed.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import multiprocessing as mp
import shutil
import subprocess
import time
from pathlib import Path

import aio_pika
import docker
import pandas as pd

from rmqbench.workload.consumer import ConsumerConfig, run_consumer
from rmqbench.workload.control import WorkerControl
from rmqbench.workload.pacing import RateProfile
from rmqbench.workload.producer import ProducerConfig, run_producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("dev_run")


def kill_container(name: str) -> None:
    """Kill container via Docker SDK or CLI."""
    logger.info("Killing container %s...", name)
    try:
        client = docker.from_env()
        client.containers.get(name).kill()
    except Exception:  # noqa: BLE001
        subprocess.run(["docker", "kill", name], check=True)


def start_container(name: str) -> None:
    """Start container via Docker SDK or CLI."""
    logger.info("Starting container %s...", name)
    try:
        client = docker.from_env()
        client.containers.get(name).start()
    except Exception:  # noqa: BLE001
        subprocess.run(["docker", "start", name], check=True)


def wait_broker_healthy(amqp_url: str, timeout: float = 30.0) -> None:
    """Wait for broker at amqp_url to accept AMQP connections."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            async def _check() -> None:
                conn = await aio_pika.connect(amqp_url, timeout=2.0)
                await conn.close()

            asyncio.run(_check())
            logger.info("Broker at %s is healthy and accepting connections", amqp_url)
            return
        except Exception:  # noqa: BLE001
            time.sleep(0.5)
    raise TimeoutError(f"Broker at {amqp_url} failed to become healthy within {timeout}s")


async def setup_topology(queue_name: str, queue_type: str, amqp_url: str) -> None:
    """Declare durable exchange and queue, deleting previous queue if type differs."""
    conn = await aio_pika.connect(amqp_url)
    async with conn:
        channel = await conn.channel()

        ch_cleanup = await conn.channel()
        try:
            temp_q = await ch_cleanup.get_queue(queue_name, ensure=False)
            await temp_q.delete(if_empty=False, if_unused=False)
        except Exception:  # noqa: BLE001, S110
            pass
        finally:
            try:
                await ch_cleanup.close()
            except Exception:  # noqa: BLE001, S110
                pass

        exchange = await channel.declare_exchange("bench.x", type="direct", durable=True)
        args: dict[str, str | int] = {"x-queue-type": queue_type}
        if queue_type == "quorum":
            args["x-delivery-limit"] = 20
            args["x-quorum-initial-group-size"] = 1
        queue = await channel.declare_queue(queue_name, durable=True, arguments=args)
        await queue.bind(exchange, routing_key=queue_name)
        await queue.purge()
    logger.info("Topology ready: exchange=bench.x, queue=%s (%s)", queue_name, queue_type)


def run_baseline_scenario(queue_type: str, out_root: Path) -> bool:
    """Acceptance Item 2: 1P + 1C, 10s @ 500 msg/s, confirms on. sent == acked == delivered_distinct."""
    logger.info("=== Starting Baseline Verification: queue_type=%s ===", queue_type)
    run_dir = out_root / f"baseline_{queue_type}"
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)

    queue_name = "bench.q.0"
    amqp_url = "amqp://bench:bench@rabbit1:5672/"
    wait_broker_healthy(amqp_url)
    asyncio.run(setup_topology(queue_name, queue_type, amqp_url))

    ctx = mp.get_context("spawn")
    ctl = WorkerControl(n_producers_or_use_mp=1, n_consumers=1, use_mp=True)
    duration_s = 10.0
    rate = 500.0

    prod_cfg = ProducerConfig(
        run_id=f"dev-baseline-{queue_type}",
        producer_id=0,
        endpoints=[("rabbit1", 5672)],
        queue_names=[queue_name],
        profile=RateProfile(base_rate=rate),
        size_bytes=128,
        padding_seed=42,
        confirms=True,
        persistent=True,
        max_inflight=100,
        confirm_timeout_s=5.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )

    cons_cfg = ConsumerConfig(
        run_id=f"dev-baseline-{queue_type}",
        consumer_id=0,
        part=0,
        endpoints=[("rabbit1", 5672)],
        queue_name=queue_name,
        prefetch=100,
        ack="manual",
        processing_ms=0.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )

    p_cons = ctx.Process(target=run_consumer, args=(cons_cfg, ctl))
    p_prod = ctx.Process(target=run_producer, args=(prod_cfg, ctl))

    p_cons.start()
    p_prod.start()

    time.sleep(1.0)
    t_start = time.monotonic_ns() + int(0.2 * 1e9)
    ctl.t_start_ns.value = t_start
    ctl.producers_stop_at_ns.value = t_start + int(duration_s * 1e9)

    logger.info("Workload running for %.1fs...", duration_s)
    p_prod.join(timeout=duration_s + 15.0)

    # Drain backlog
    logger.info("Draining backlog...")
    ctl.drain_event.set()
    time.sleep(2.0)
    ctl.stop_event.set()
    p_cons.join(timeout=10.0)

    # Verification assertions
    pub_df = pd.read_parquet(run_dir / "producer-0.parquet")
    deliv_df = pd.read_parquet(run_dir / "consumer-0.part0.parquet")

    sent = len(pub_df)
    acked = len(pub_df[pub_df["outcome"] == 1])
    deliv_distinct = len(deliv_df[["producer_id", "seq"]].drop_duplicates())
    duplicates = len(deliv_df) - deliv_distinct

    logger.info(
        "Results [%s]: sent=%d, acked=%d, delivered_distinct=%d, duplicates=%d",
        queue_type,
        sent,
        acked,
        deliv_distinct,
        duplicates,
    )
    assert sent == acked == deliv_distinct, (
        f"Mismatch: sent={sent}, acked={acked}, delivered={deliv_distinct}"
    )
    assert duplicates == 0, f"Duplicates detected: {duplicates}"
    assert sent >= 4800, f"Expected approx 5000 messages, got {sent}"
    logger.info("=== Baseline Verification PASS [%s] ===", queue_type)
    return True


def run_broker_kill_scenario(out_root: Path) -> bool:
    """Acceptance Item 3: Broker kill mid-run, link restored, skipped_slots > 0."""
    logger.info("=== Starting Broker Kill Scenario ===")
    run_dir = out_root / "broker_kill"
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)

    queue_name = "bench.q.0"
    amqp_url = "amqp://bench:bench@rabbit1:5672/"
    wait_broker_healthy(amqp_url)
    asyncio.run(setup_topology(queue_name, "quorum", amqp_url))

    ctx = mp.get_context("spawn")
    ctl = WorkerControl(n_producers_or_use_mp=1, n_consumers=1, use_mp=True)
    duration_s = 15.0

    prod_cfg = ProducerConfig(
        run_id="dev-broker-kill",
        producer_id=0,
        endpoints=[("rabbit1", 5672)],
        queue_names=[queue_name],
        profile=RateProfile(base_rate=500.0),
        size_bytes=128,
        padding_seed=1,
        confirms=True,
        persistent=True,
        max_inflight=100,
        confirm_timeout_s=5.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )

    cons_cfg = ConsumerConfig(
        run_id="dev-broker-kill",
        consumer_id=0,
        part=0,
        endpoints=[("rabbit1", 5672)],
        queue_name=queue_name,
        prefetch=100,
        ack="manual",
        processing_ms=0.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )

    p_cons = ctx.Process(target=run_consumer, args=(cons_cfg, ctl))
    p_prod = ctx.Process(target=run_producer, args=(prod_cfg, ctl))

    p_cons.start()
    p_prod.start()

    time.sleep(1.0)
    t_start = time.monotonic_ns() + int(0.2 * 1e9)
    ctl.t_start_ns.value = t_start
    ctl.producers_stop_at_ns.value = t_start + int(duration_s * 1e9)

    # Wait 3 seconds of active publishing, then kill broker
    time.sleep(3.0)
    kill_container("rabbit1")

    # 3 second outage
    time.sleep(3.0)
    start_container("rabbit1")
    wait_broker_healthy(amqp_url)

    logger.info("Waiting for producer to finish after recovery...")
    p_prod.join(timeout=duration_s + 20.0)
    ctl.drain_event.set()
    time.sleep(2.0)
    ctl.stop_event.set()
    p_cons.join(timeout=10.0)

    # Verify event emissions and skipped slots
    events_file = run_dir / "events.jsonl"
    events_text = events_file.read_text(encoding="utf-8")
    assert "connection_lost" in events_text, "Missing connection_lost event in events.jsonl"
    assert "connection_restored" in events_text, "Missing connection_restored event in events.jsonl"

    pub_df = pd.read_parquet(run_dir / "producer-0.parquet")
    assert len(pub_df) > 0, "Producer log empty"

    stats_csv = run_dir / "worker_stats-producer0.csv"
    assert stats_csv.exists(), "worker_stats-producer0.csv missing"
    stats_df = pd.read_csv(stats_csv)
    max_skipped = float(stats_df["skipped_slots"].max()) if len(stats_df) > 0 else 0.0
    logger.info("Broker kill test max skipped slots: %f", max_skipped)
    assert max_skipped > 0, f"Expected skipped_slots > 0 after outage, got {max_skipped}"

    logger.info("=== Broker Kill Scenario PASS ===")
    return True


def run_consumer_crash_scenario(out_root: Path) -> bool:
    """Acceptance Item 4: Consumer crash via crash_event, part flushed, replacement spawns, redelivered=True."""
    logger.info("=== Starting Consumer Crash Scenario ===")
    run_dir = out_root / "consumer_crash"
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)

    queue_name = "bench.q.0"
    amqp_url = "amqp://bench:bench@rabbit1:5672/"
    wait_broker_healthy(amqp_url)
    asyncio.run(setup_topology(queue_name, "quorum", amqp_url))

    ctx = mp.get_context("spawn")
    ctl = WorkerControl(n_producers_or_use_mp=1, n_consumers=1, use_mp=True)
    duration_s = 10.0

    prod_cfg = ProducerConfig(
        run_id="dev-cons-crash",
        producer_id=0,
        endpoints=[("rabbit1", 5672)],
        queue_names=[queue_name],
        profile=RateProfile(base_rate=200.0),
        size_bytes=128,
        padding_seed=99,
        confirms=True,
        persistent=True,
        max_inflight=50,
        confirm_timeout_s=5.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )

    cons_cfg_0 = ConsumerConfig(
        run_id="dev-cons-crash",
        consumer_id=0,
        part=0,
        endpoints=[("rabbit1", 5672)],
        queue_name=queue_name,
        prefetch=50,
        ack="manual",
        processing_ms=15.0,  # 15ms processing delay ensures unacknowledged in-flight messages
        heartbeat_s=5,
        out_dir=run_dir,
    )

    p_cons_0 = ctx.Process(target=run_consumer, args=(cons_cfg_0, ctl))
    p_prod = ctx.Process(target=run_producer, args=(prod_cfg, ctl))

    p_cons_0.start()
    p_prod.start()

    time.sleep(1.0)
    t_start = time.monotonic_ns() + int(0.2 * 1e9)
    ctl.t_start_ns.value = t_start
    ctl.producers_stop_at_ns.value = t_start + int(duration_s * 1e9)

    # Wait 2.5 seconds, then trigger consumer crash
    time.sleep(2.5)
    logger.info("Injecting consumer crash via ctl.request_crash(0)...")
    ctl.request_crash(0)
    p_cons_0.join(timeout=5.0)
    logger.info("Consumer process 0 terminated with exitcode %s", p_cons_0.exitcode)
    assert p_cons_0.exitcode in (137, -9), f"Unexpected exitcode: {p_cons_0.exitcode}"

    # Clear crash event so replacement consumer does not immediately crash
    ctl.crash_events[0].clear()

    # Spawn replacement consumer for part 1
    logger.info("Spawning replacement consumer (part 1)...")
    cons_cfg_1 = ConsumerConfig(
        run_id="dev-cons-crash",
        consumer_id=0,
        part=1,
        endpoints=[("rabbit1", 5672)],
        queue_name=queue_name,
        prefetch=50,
        ack="manual",
        processing_ms=0.0,
        heartbeat_s=5,
        out_dir=run_dir,
    )
    p_cons_1 = ctx.Process(target=run_consumer, args=(cons_cfg_1, ctl))
    p_cons_1.start()

    logger.info("Waiting for producer to complete...")
    p_prod.join(timeout=duration_s + 10.0)

    logger.info("Draining replacement consumer...")
    ctl.drain_event.set()
    time.sleep(2.0)
    ctl.stop_event.set()
    p_cons_1.join(timeout=10.0)

    part0 = pd.read_parquet(run_dir / "consumer-0.part0.parquet")
    part1 = pd.read_parquet(run_dir / "consumer-0.part1.parquet")
    combined = pd.concat([part0, part1], ignore_index=True)

    redeliveries = int(combined["redelivered"].sum())
    logger.info(
        "Consumer parts: part0=%d, part1=%d, total=%d, redeliveries=%d",
        len(part0),
        len(part1),
        len(combined),
        redeliveries,
    )
    assert len(part0) > 0, "Part 0 parquet file is empty"
    assert len(part1) > 0, "Part 1 parquet file is empty"
    assert redeliveries > 0, f"Expected redeliveries > 0 after crash, got {redeliveries}"

    events_text = (run_dir / "events.jsonl").read_text(encoding="utf-8")
    assert "crash_injected" in events_text, "Missing crash_injected event"

    logger.info("=== Consumer Crash Scenario PASS ===")
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 1 dev verification runner")
    parser.add_argument(
        "--scenario",
        choices=["all", "baseline", "broker-kill", "consumer-crash"],
        default="all",
    )
    parser.add_argument("--out-dir", default="/tmp/rmqbench_dev_run")
    args = parser.parse_args()

    out_root = Path(args.out_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    if args.scenario in ("all", "baseline"):
        run_baseline_scenario("classic", out_root)
        run_baseline_scenario("quorum", out_root)
    if args.scenario in ("all", "broker-kill"):
        run_broker_kill_scenario(out_root)
    if args.scenario in ("all", "consumer-crash"):
        run_consumer_crash_scenario(out_root)

    print("\nALL PHASE 1 DEV RUN VERIFICATION CHECKS PASSED.")


if __name__ == "__main__":
    main()
