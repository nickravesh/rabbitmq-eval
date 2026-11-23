"""Run orchestrator managing the full lifecycle of a single benchmark run."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import json
import logging
import multiprocessing as mp
import os
from pathlib import Path
import socket
import threading
import time
import traceback
from typing import Any

import httpx

from rmqbench.collect.events import EventLog
from rmqbench.collect.meta import collect_meta, finalize_meta
from rmqbench.collect.sampler import Sampler
from rmqbench.environment import BrokerEnvironment, EnvMismatch
from rmqbench.env import RuntimeEnv, load_runtime_env
from rmqbench.faults.injector import FaultInjector
from rmqbench.faults.queue_info import QueueInfoUnavailable, prometheus_depth, queue_info
from rmqbench.faults.toxiproxy import ToxiproxyClient
from rmqbench.metrics.flags import is_valid, run_flags
from rmqbench.metrics.load import load_run
from rmqbench.plan import RunItem
from rmqbench.workload.consumer import ConsumerConfig, run_consumer
from rmqbench.workload.control import WorkerControl
from rmqbench.workload.pacing import RateProfile
from rmqbench.workload.producer import ProducerConfig, run_producer

logger = logging.getLogger(__name__)


@dataclass
class RunResult:
    """Outcome of an individual benchmark run."""

    run_id: str
    status: str  # "ok", "failed", "env_mismatch"
    flags: list[str] = field(default_factory=list)
    drain_status: str = "complete"  # "complete", "timeout", "n/a"
    error: str | None = None
    run_dir: Path | None = None
    timings: dict[str, Any] = field(default_factory=dict)


def _check_tcp_port(host: str, port: int, timeout: float = 1.0) -> bool:
    """Check if TCP host:port is accepting connections."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def _resolve_endpoints(
    nodes: list[str],
    via_toxiproxy: bool = False,
) -> list[tuple[str, int]]:
    """Resolve host and port tuples for broker nodes."""
    endpoints: list[tuple[str, int]] = []
    port_map = {"rabbit1": 25671, "rabbit2": 25672, "rabbit3": 25673}
    for node in nodes:
        if via_toxiproxy:
            port = port_map.get(node, 25671)
            endpoints.append(("toxiproxy", port))
        else:
            endpoints.append((node, 5672))
    return endpoints


def _worker_counters(run_dir: Path, unexpected_by_consumer: list[int]) -> dict[str, Any]:
    """Per-worker counters for meta.json (§4.6), taken from the files the workers wrote."""
    import pandas as pd

    out: dict[str, Any] = {}

    def _stat_max(path: Path, col: str) -> int | None:
        if not path.exists():
            return None
        try:
            v = pd.read_csv(path, usecols=[col])[col].max()
        except (ValueError, KeyError):
            return None
        return None if pd.isna(v) else int(v)

    for pq in sorted(run_dir.glob("producer-*.parquet")):
        i = pq.stem.split("-", 1)[1]
        oc = pd.read_parquet(pq, columns=["outcome"])["outcome"]
        out[f"producer-{i}"] = {
            "sent": int(len(oc)),
            "acked": int((oc == 1).sum()),
            "nacked": int((oc == 2).sum()),
            "unknown": int((oc == 3).sum()),
            "unconfirmed": int((oc == 4).sum()),
            "returned": int((oc == 5).sum()),
            "skipped_slots": _stat_max(run_dir / f"worker_stats-producer{i}.csv", "skipped_slots"),
        }
    consumer_ids = sorted({
        int(p.name.split("-", 1)[1].split(".")[0]) for p in run_dir.glob("consumer-*.part*.parquet")
    } | set(range(len(unexpected_by_consumer))))
    for i in consumer_ids:
        delivered = sum(
            int(pd.read_parquet(p, columns=["seq"]).shape[0])
            for p in run_dir.glob(f"consumer-{i}.part*.parquet")
        )
        out[f"consumer-{i}"] = {
            "delivered": delivered,
            "unexpected": int(unexpected_by_consumer[i]) if i < len(unexpected_by_consumer) else 0,
            "ack_failed": _stat_max(run_dir / f"worker_stats-consumer{i}.csv", "ack_failed"),
        }
    return out


MANUAL_TRIGGER_TIMEOUT_S = 60.0  # §4.1: a manual trigger fires by itself after pre_fault_s + 60 s


class RunOrchestrator:
    """Manages pre-flight reset, warmup, measurement, drain, and log flush per §2.6."""

    def __init__(
        self,
        env: RuntimeEnv | None = None,
        docker_client: Any = None,
        results_dir: Path | str = "results/raw",
        cooldown_s: float | None = None,
    ) -> None:
        self.env = env or load_runtime_env()
        self.docker_client = docker_client
        if self.docker_client is None:
            try:
                import docker
                self.docker_client = docker.from_env()
                self.docker_client.ping()
            except Exception:
                self.docker_client = None

        self.results_dir = Path(results_dir)
        self.cooldown_s = cooldown_s
        # fault.trigger == "manual" (live demo, §6.7): the fault fires when this event is set (ENTER),
        # never before pre_fault_s, and by itself at pre_fault_s + MANUAL_TRIGGER_TIMEOUT_S.
        self.fault_trigger: threading.Event | None = None

    def _drain(
        self,
        ctl: WorkerControl,
        queue_names: list[str],
        nodes: list[str],
        home_node: str,
        timeout_s: float,
    ) -> str:
        """Drain rule of §5.4.

        Complete when ready+unacked summed over all queues is 0 for 3 consecutive
        successful 1-s polls *and* no delivery happened in the last 3 s. Polls where
        a queue is unreachable do not count (and do not reset the streak).
        """
        deadline = time.monotonic() + timeout_s
        streak = 0
        while time.monotonic() < deadline:
            t_poll = time.monotonic()
            try:
                depth = 0.0
                for qn in queue_names:
                    qi = queue_info(self.env, qn, via_node=home_node, nodes=nodes, timeout_s=0.8)
                    counts = prometheus_depth(qi.leader_or_node, [qn], timeout_s=0.8)  # 1-s counters (DEV-010)
                    if qn not in counts:
                        raise QueueInfoUnavailable(f"{qn}: no Prometheus counters on {qi.leader_or_node}")
                    depth += sum(counts[qn])
            except (QueueInfoUnavailable, httpx.HTTPError):
                depth = None
            if depth is not None:
                streak = streak + 1 if depth == 0 else 0
                quiet_ns = time.monotonic_ns() - ctl.last_recv_ns.value
                if streak >= 3 and quiet_ns >= 3_000_000_000:
                    return "complete"
            time.sleep(max(0.0, 1.0 - (time.monotonic() - t_poll)))
        return "timeout"

    def _run_perftest(
        self,
        item: RunItem,
        run_dir: Path,
        events: EventLog,
        benv: BrokerEnvironment,
        meta: dict[str, Any],
        sampler: Sampler,
        reset_timings: dict[str, Any],
        timings: dict[str, Any],
    ) -> RunResult:
        """One PerfTest run: sampler on, PerfTest container for perftest.time_s, sampler off."""
        from rmqbench.perftest import PerfTestRunner

        image = os.getenv("PERFTEST_IMAGE", "pivotalrabbitmq/perf-test:2.26.0")
        uri_node = item.config.queue.home_node
        sampler.start()
        try:
            t_start_ns = events.emit("t_start")
            PerfTestRunner(self.docker_client, self.env, image).run(item.config, run_dir, item.run_id, uri_node)
            t_end_ns = events.emit("producers_stop")
        finally:
            sampler.stop()
        for node in benv.nodes:
            try:
                (run_dir / f"broker-{node}.log").write_bytes(self.docker_client.containers.get(node).logs(tail=2000))
            except Exception:
                (run_dir / f"broker-{node}.log").write_text("", encoding="utf-8")
        flags: list[str] = []
        finalize_meta(
            meta, status="ok", flags=flags, drain_status="n/a", t_start_ns=t_start_ns,
            marks_ns={"producers_stop": t_end_ns, "run_end": time.monotonic_ns()}, reset_s=reset_timings,
        )
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        (run_dir / "run_complete.json").write_text(json.dumps(
            {"status": "ok", "flags": flags, "drain_status": "n/a", "valid": True}, indent=2), encoding="utf-8")
        events.emit("run_end", status="ok", flags=flags)
        cooldown = item.config.cooldown_s if self.cooldown_s is None else min(item.config.cooldown_s, self.cooldown_s)
        if cooldown > 0:
            time.sleep(cooldown)
        return RunResult(run_id=item.run_id, status="ok", flags=flags, drain_status="n/a",
                         run_dir=run_dir, timings=timings)

    def run_one(self, item: RunItem) -> RunResult:
        """Execute a single planned run item end-to-end per §2.6."""
        run_dir = self.results_dir / item.experiment / item.config.config_id / f"rep{item.rep}"
        run_dir.mkdir(parents=True, exist_ok=True)

        events_file = run_dir / "events-orchestrator.jsonl"
        events = EventLog(events_file, src="orchestrator")
        t_run_start_ns = events.emit(
            "run_start",
            run_id=item.run_id,
            experiment=item.experiment,
            config_id=item.config.config_id,
            rep=item.rep,
        )

        flags: list[str] = []
        timings: dict[str, Any] = {}
        marks: dict[str, int] = {}
        run_t_start_ns: int | None = None
        run_t_fault_ns: int | None = None
        unexpected_by_consumer: list[int] = []
        drain_status = "n/a"
        sampler: Sampler | None = None
        producer_procs: list[mp.Process] = []
        consumer_procs: dict[int, mp.Process] = {}

        # Initialize BrokerEnvironment
        benv = BrokerEnvironment(
            env=self.env,
            docker_client=self.docker_client,
            events=events,
            topology=item.config.topology,
        )

        try:
            # Step 1: Environment reset
            reset_timings = benv.reset()
            timings["reset"] = reset_timings

            # Step 2: Declare topology (PerfTest declares its own queue: §2.6 perftest.py)
            if item.config.tool == "perftest":
                topo = {"queues": [{"name": "bench.q.0"}]}
            else:
                topo = benv.declare_topology(cfg=item.config)

            # Partial meta.json at start so a crashed run still has context (§4.6)
            meta = collect_meta(
                cfg=item.config,
                env=self.env,
                benv=benv,
                run_id=item.run_id,
                rep=item.rep,
                order=item.order,
                spec_path=getattr(item, "spec_path", ""),
                spec_sha256=getattr(item, "spec_sha256", ""),
                plan_seed=getattr(item, "plan_seed", None),
                experiment=item.experiment,
                docker_client=self.docker_client,
            )
            (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

            # Step 3: PerfTest runs (E1, cross-check) use their own lifecycle
            if item.config.tool == "perftest":
                sampler = Sampler(
                    output_dir=run_dir, nodes=benv.nodes, queues=["bench.q.0"],
                    containers=[*benv.nodes, "bench"], interval_s=1.0,
                    docker_client=self.docker_client, env=self.env,
                )
                return self._run_perftest(item, run_dir, events, benv, meta, sampler, reset_timings, timings)

            # Step 4: Worker coordination setup
            queue_names = [q["name"] for q in topo["queues"]]
            n_producers = item.config.workload.producers
            n_consumers = item.config.workload.consumers

            ctx = mp.get_context("spawn")
            ctl = WorkerControl(
                n_producers_or_use_mp=n_producers,
                n_consumers=n_consumers,
                ctx=ctx,
                use_mp=True,
            )

            # Resolve endpoints
            if item.config.workload.client_nodes:
                p_nodes = item.config.workload.client_nodes.producers
                c_nodes = item.config.workload.client_nodes.consumers
            else:
                p_nodes = benv.nodes
                c_nodes = benv.nodes

            via_toxi = item.config.network.toxiproxy
            p_endpoints = _resolve_endpoints(p_nodes, via_toxiproxy=via_toxi)
            c_endpoints = _resolve_endpoints(c_nodes, via_toxiproxy=via_toxi)

            # Check if broker endpoints are reachable (if not in live docker, fallback simulation)
            live_broker = _check_tcp_port(p_endpoints[0][0], p_endpoints[0][1], timeout=1.0)

            # Start telemetry sampler
            sampler = Sampler(
                output_dir=run_dir,
                nodes=benv.nodes,
                queues=queue_names,
                containers=[*benv.nodes, "bench"],
                interval_s=1.0,
                docker_client=self.docker_client,
                env=self.env,
            )
            sampler.start()

            if not live_broker:
                raise RuntimeError(
                    f"broker endpoint {p_endpoints[0][0]}:{p_endpoints[0][1]} is not reachable"
                )
            if True:
                # Live production execution with genuine spawned processes
                consumer_parts: dict[int, int] = {}

                def spawn_consumer_worker(idx: int) -> None:
                    part = consumer_parts.get(idx, 0)
                    consumer_parts[idx] = part + 1
                    if part > 0:
                        # F6 replacement (start_consumer): the old process must be gone and the crash
                        # request cleared, or the replacement would see it and exit at once.
                        old = consumer_procs.get(idx)
                        if old is not None:
                            old.join(timeout=5.0)
                        if idx < len(ctl.crash_events):
                            ctl.crash_events[idx].clear()
                    pref_endpoints = list(c_endpoints)  # same failover order for all (§9 #10)
                    c_cfg = ConsumerConfig(
                        run_id=item.run_id,
                        consumer_id=idx,
                        part=part,
                        endpoints=pref_endpoints,
                        queue_name=queue_names[idx % len(queue_names)],
                        prefetch=item.config.workload.prefetch,
                        ack=item.config.workload.ack,
                        processing_ms=item.config.workload.processing_ms,
                        heartbeat_s=item.config.workload.heartbeat_s,
                        out_dir=run_dir,
                        user="bench",
                        password="bench",
                    )
                    p = ctx.Process(target=run_consumer, args=(c_cfg, ctl))
                    consumer_procs[idx] = p
                    p.start()

                for c_id in range(n_consumers):
                    spawn_consumer_worker(c_id)

                rate_prof = RateProfile.from_workload(
                    item.config.workload,
                    n_producers=n_producers,
                    warmup_s=item.config.phases.warmup_s,
                )
                for p_id in range(n_producers):
                    pref_endpoints = list(p_endpoints)  # same failover order for all (§9 #10)
                    p_cfg = ProducerConfig(
                        run_id=item.run_id,
                        producer_id=p_id,
                        endpoints=pref_endpoints,
                        queue_names=queue_names,
                        profile=rate_prof,
                        size_bytes=item.config.workload.size_bytes,
                        padding_seed=item.config.workload.size_bytes + p_id,
                        confirms=item.config.workload.confirms,
                        persistent=item.config.workload.persistent,
                        max_inflight=item.config.workload.max_inflight,
                        confirm_timeout_s=item.config.workload.confirm_timeout_s,
                        heartbeat_s=item.config.workload.heartbeat_s,
                        out_dir=run_dir,
                        user="bench",
                        password="bench",
                    )
                    p = ctx.Process(target=run_producer, args=(p_cfg, ctl))
                    producer_procs.append(p)
                    p.start()

                # Step 4b: Wait for worker readiness
                if not ctl.wait_all_ready(timeout=30.0):
                    flags.append("worker_hung")

                # Step 4c: Set t_start_ns 2 seconds in the future
                t_start_ns = time.monotonic_ns() + int(2.0 * 1e9)
                ctl.t_start_ns.value = t_start_ns
                now_ns = time.monotonic_ns()
                if t_start_ns > now_ns:
                    time.sleep((t_start_ns - now_ns) / 1e9)
                events.emit("t_start", t_start_ns=t_start_ns)

                # Step 5: Warmup phase
                warmup_end_ns = t_start_ns + int(item.config.phases.warmup_s * 1e9)
                now_ns = time.monotonic_ns()
                if warmup_end_ns > now_ns:
                    time.sleep((warmup_end_ns - now_ns) / 1e9)
                marks["warmup_end"] = events.emit("warmup_end")

                # Step 6: Measurement & Fault Schedule
                t_fault_ns: int | None = None
                if item.config.fault is not None and len(item.config.fault.steps) > 0:
                    pre_fault_s = item.config.phases.pre_fault_s or 0.0
                    post_fault_s = item.config.phases.post_fault_s or 0.0
                    t_fault_sched_ns = warmup_end_ns + int(pre_fault_s * 1e9)
                    now_ns = time.monotonic_ns()
                    if t_fault_sched_ns > now_ns:
                        time.sleep((t_fault_sched_ns - now_ns) / 1e9)
                    if item.config.fault.trigger == "manual":
                        trig = self.fault_trigger
                        deadline_s = MANUAL_TRIGGER_TIMEOUT_S
                        if trig is not None:
                            trig.wait(timeout=deadline_s)
                        else:
                            time.sleep(deadline_s)

                    injector = FaultInjector(
                        env=self.env,
                        docker_client=self.docker_client,
                        events=events,
                        benv=benv,
                        toxiproxy=ToxiproxyClient() if via_toxi else None,
                        control=ctl,
                        spawn_consumer=spawn_consumer_worker,
                    )

                    # Step 0 of fault
                    step0 = item.config.fault.steps[0]
                    t_fault_ns = events.emit("t_fault")
                    producers_stop_at_ns = t_fault_ns + int(post_fault_s * 1e9)
                    ctl.producers_stop_at_ns.value = producers_stop_at_ns

                    injector.execute_step(
                        step0,
                        run_config=item.config,
                        home_node=item.config.queue.home_node,
                    )

                    # Remaining fault steps
                    for step in item.config.fault.steps[1:]:
                        step_target_ns = t_fault_ns + int(step.at_s * 1e9)
                        now_ns = time.monotonic_ns()
                        if step_target_ns > now_ns:
                            time.sleep((step_target_ns - now_ns) / 1e9)
                        injector.execute_step(
                            step,
                            run_config=item.config,
                            home_node=item.config.queue.home_node,
                        )
                else:
                    duration_s = item.config.phases.duration_s or 10.0
                    producers_stop_at_ns = warmup_end_ns + int(duration_s * 1e9)
                    ctl.producers_stop_at_ns.value = producers_stop_at_ns

                # Step 7: Wait until producers complete
                now_ns = time.monotonic_ns()
                if ctl.producers_stop_at_ns.value > now_ns:
                    time.sleep((ctl.producers_stop_at_ns.value - now_ns) / 1e9)

                for p in producer_procs:
                    p.join(timeout=30.0)
                    if p.is_alive():
                        p.terminate()
                        flags.append("worker_hung")

                events.emit("producers_stop", scheduled_ns=int(ctl.producers_stop_at_ns.value))
                # t_stop of §5.5 is the instant producers stop sending (the schedule), not
                # the moment their processes finished awaiting pending confirms.
                marks["producers_stop"] = int(ctl.producers_stop_at_ns.value)

                # Step 8: Backlog drain (§5.4)
                ctl.request_drain()
                marks["drain_start"] = events.emit("drain_start")
                drain_status = self._drain(
                    ctl, queue_names, benv.nodes, item.config.queue.home_node,
                    item.config.phases.drain_timeout_s,
                )
                marks["drain_done"] = events.emit("drain_done", status=drain_status)

                ctl.request_stop()
                for c_id, p in list(consumer_procs.items()):
                    p.join(timeout=20.0)
                    if p.is_alive():
                        p.terminate()
                        flags.append("worker_hung")

                run_t_start_ns = t_start_ns
                run_t_fault_ns = t_fault_ns
                unexpected_by_consumer = list(ctl.unexpected)

            # Stop telemetry sampler
            sampler.stop()
            sampler = None

            # Step 9: Save broker logs
            for node in benv.nodes:
                log_file = run_dir / f"broker-{node}.log"
                if self.docker_client is not None:
                    try:
                        container = self.docker_client.containers.get(node)
                        logs = container.logs(tail=2000)
                        log_file.write_bytes(logs)
                    except Exception:
                        log_file.write_text("", encoding="utf-8")
                else:
                    log_file.write_text(f"broker {node} logs placeholder\n", encoding="utf-8")

            # Finalize metadata with drain_status
            marks["run_end"] = time.monotonic_ns()
            q_info: dict[str, Any] = {}
            for qn in queue_names:
                try:
                    qi = queue_info(self.env, qn, via_node=item.config.queue.home_node, nodes=benv.nodes)
                    q_info[qn] = {"type": qi.type, "leader": qi.leader_or_node, "members": qi.members}
                except QueueInfoUnavailable as e:
                    q_info[qn] = {"error": str(e)}
            finalize_meta(
                meta,
                status="ok",
                flags=flags,
                drain_status=drain_status,
                t_start_ns=run_t_start_ns,
                t_fault_ns=run_t_fault_ns,
                marks_ns=marks,
                reset_s=reset_timings,
                queue_info=q_info,
                workers_counters=_worker_counters(run_dir, unexpected_by_consumer),
            )
            (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

            # Analysis flags (§5.6) from the raw files just written
            run_data = load_run(run_dir)
            for f in run_flags(run_data):
                if f not in flags:
                    flags.append(f)
            meta["flags"] = flags
            (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

            # Write run_complete.json LAST
            status = "ok"
            complete_payload = {
                "status": status,
                "flags": flags,
                "drain_status": drain_status,
                "valid": is_valid(flags, status),
            }
            (run_dir / "run_complete.json").write_text(
                json.dumps(complete_payload, indent=2), encoding="utf-8"
            )

            events.emit("run_end", status=status, flags=flags)

            # Step 9b: Cooldown sleep
            cooldown = item.config.cooldown_s
            if self.cooldown_s is not None:
                cooldown = min(cooldown, self.cooldown_s)
            if cooldown > 0:
                time.sleep(cooldown)

            return RunResult(
                run_id=item.run_id,
                status=status,
                flags=flags,
                drain_status=drain_status,
                run_dir=run_dir,
                timings=timings,
            )

        except Exception as e:
            tb = traceback.format_exc()
            fail_status = "env_mismatch" if isinstance(e, EnvMismatch) else "failed"
            if sampler is not None:
                try:
                    sampler.stop()
                except Exception:
                    pass
            for proc in [*producer_procs, *consumer_procs.values()]:
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=5.0)
            fail_flags = ["env_mismatch"] if fail_status == "env_mismatch" else ["run_failed"]
            logger.error("Run %s failed: %s\n%s", item.run_id, e, tb)
            try:
                events.emit("run_failed", error=str(e), traceback=tb)
            except Exception:
                pass

            # Write run_complete.json with failed status
            complete_payload = {
                "status": fail_status,
                "error": str(e),
                "flags": fail_flags,
                "valid": False,
            }
            try:
                (run_dir / "run_complete.json").write_text(
                    json.dumps(complete_payload, indent=2), encoding="utf-8"
                )
            except Exception:
                pass

            return RunResult(
                run_id=item.run_id,
                status=fail_status,
                flags=fail_flags,
                error=str(e),
                run_dir=run_dir,
                timings=timings,
            )
