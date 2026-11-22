# Implementation Plan — Performance and Reliability Evaluation of RabbitMQ Under Variable Workloads and Failure Conditions

| | |
|---|---|
| **Course / project** | Distributed Systems — experimental evaluation, scenario "Reproducing Results" (no paper to reproduce) |
| **Deliverables** | (1) live demo in class, (2) slides with results |
| **Deadline** | Tuesday 8 December 2026 (data freeze: Friday 4 December) |
| **Plan written** | Saturday 21 November 2026 (17 days to the deadline) |
| **Reader** | An AI coding agent with full access to the MacBook, Docker Desktop, the file system and the internet |
| **Source design** | The proposal delivered in chat on 20 November 2026. This plan implements that design and does not change it; every deviation is listed in §10 |
| **Version pins** | Verified on 21 November 2026 (see §3.1) |

---

## 0. How to use this plan

**Ground rules for the coding agent (apply to every section):**

1. **Do not change the design.** If something is impossible or wrong, write it to `docs/DEVIATIONS.md` (what, why, what you did instead) and continue with the closest faithful alternative. Never "simplify away" an item in §1.
2. **Verify before moving on.** Each build phase in §8 has acceptance criteria. A phase is not done until every box is ticked and the evidence (command output) is saved under `docs/evidence/phase-N.txt`.
3. **Never silently re-run.** A failed or suspicious run is diagnosed first (§7.7). Failed runs are kept, renamed and listed; they are never overwritten until green.
4. **The host needs only Docker Desktop, `make` and `git`.** Everything else (Python, uv, analysis, tests, PerfTest, Marp) runs in containers.
5. **One clock rule:** every timestamp stored anywhere is `time.monotonic_ns()` taken inside a container of the Docker VM. No wall-clock values are used for computation (wall-clock is stored only in `meta.json` for humans).
6. **Commit after every phase** and tag it `phase-0` … `phase-7`.
7. **Keep a work log** at `docs/WORKLOG.md` (one line per significant action, with date). The user will read it.

**Document map:** §1 design choices and rationale · §2 file-by-file specification · §3 environment · §4 experiments · §5 metrics · §6 data pipeline, charts, slides, demo · §7 QA and testing rules · §8 build order · §9 ambiguities resolved · §10 changes I recommend · Appendix A master checklist.

---

## 1. Design choices and why (do not simplify these away)

Each row is a deliberate decision. The last column says what breaks if it is removed.

| # | Decision | Why | What breaks if "simplified" |
|---|---|---|---|
| D1 | **Own Python harness for all experiments except peak throughput; PerfTest (official Java tool) only for peak throughput (E1) and as a cross-check** | The objectives include *message delivery reliability* and *recovery*. PerfTest reports rates and latency but cannot tell you which messages were lost or duplicated, and cannot align events with injected faults. Only a harness that stamps every message `(producer_id, seq, t_send)` can do per-message accounting. PerfTest is kept because a Python client may saturate before the broker does; PerfTest provides a trusted ceiling and validates the harness. | Without the harness: no loss/duplicate/outage numbers. Without PerfTest: no way to prove the harness is not the bottleneck. |
| D2 | **Everything runs in Docker Compose on one network, including the load generators** | One Linux kernel = one monotonic clock shared by all containers, so `t_recv − t_send` across processes is valid. Clients talk to `rabbit1:5672` directly, avoiding macOS host↔VM port-forwarding noise. Anyone with Docker can reproduce. | Mixed host/container clients make latency values meaningless (different clocks). |
| D3 | **The orchestrator runs inside the `bench` container with `/var/run/docker.sock` mounted** | Fault timestamps are taken with the same clock as message timestamps. It can `kill`, `stop`, `start`, `pause` containers and disconnect networks through the Docker SDK. | A host-side orchestrator logs fault times on a different clock than the workers. |
| D4 | **Single node for baselines; 3-node cluster for failover and replication cost** | Classic queues are not replicated in 4.x; quorum queues are the replicated type. A single node cannot show leader election, quorum loss or failover. Single-node vs 3-node comparison on quorum queues shows the replication cost. | No failover or quorum-loss experiments. |
| D5 | **Each experiment is a YAML spec; one orchestrator executes all of them** | The spec is the reproducibility contract: a reviewer reads the YAML to see exactly what was run. One code path = one place for bugs. | Ad-hoc scripts per experiment diverge and cannot be re-run identically. |
| D6 | **Report relative results, not absolute numbers** | Docker Desktop's Linux VM on a laptop (shared CPU, thermals, virtual disk, correlated failures) cannot give publishable absolute numbers. Comparisons (classic vs quorum, confirms on/off, single vs cluster) remain valid because the same environment is used for all of them. | Over-claiming; the professor values honest measurements. Every figure caption and the threats-to-validity slide must say this. |
| D7 | **aio-pika 10.2.3 with a plain (non-robust) connection and an explicit reconnect loop (250 ms retry)** | Asyncio publisher confirms let thousands of publishes be in flight (pika's blocking confirms wait per message and cap the rate). Verified in the installed source: `connect_robust` has a **default `reconnect_interval` of 5 s** and robust channels pause 1 s before reopening, which would be added silently to every measured recovery time. Own loop = recovery time that reflects the broker, and every reconnect step is logged. | Using `connect_robust` with defaults inflates recovery by ~5–6 s and hides it. |
| D8 | **Compare classic vs quorum queues** | In RabbitMQ 4.x classic mirroring is gone; classic queues are non-replicated and quorum queues are the replicated, Raft-based type. That comparison is the central story of the project. | Without it there is nothing to compare under failure. |
| D9 | **Open-loop (scheduled) load generation; log scheduling lag; report a coordinated-omission-corrected latency as a secondary series** | A producer that sleeps `1/rate` after each send slows down when the broker slows down, hiding latency growth. Producers follow a fixed schedule (`next_intended += interval`); `t_intended` and `t_send` are both stored; lag = `t_send − t_intended`. | Latency under load looks better than it is. |
| D10 | **Timestamps: `time.monotonic_ns()` everywhere** | System-wide on one kernel, immune to NTP/sleep jumps, shared across containers (verified by `make check-clock`). | Wall-clock jumps corrupt latencies. |
| D11 | **Raw per-message logs held in memory (`array.array`) and dumped to Parquet at end of run** | Writing during the run perturbs the measurement. A broker crash does not kill the harness processes, so end-of-run dump is safe. Crash-injected consumers flush before dying (§2.6). | Per-message disk I/O during a run distorts latency. |
| D12 | **Client logs are ground truth; broker/management-API samples are context only** | The broker's view of itself is delayed and aggregated; the guarantee being tested is what *clients* observe. | Confusing broker stats with delivered messages. |
| D13 | **Fresh broker per run: stop containers, wipe volumes, start, re-form cluster, declare topology** | Removes carry-over state (Raft logs, message-store files, memory fragmentation) between runs; makes each run independent. Costs ~25 s (single) / ~60 s (cluster) per run and is budgeted in §4.7. | Run N influences run N+1; variance is understated. |
| D14 | **Repetitions with randomized complete-block order; aggregate with medians and min–max; never average percentiles** | Randomizing configurations within each repetition block spreads thermal/background drift. Averaging p99s is statistically meaningless. | Drift correlates with a configuration; misleading tail latency. |
| D15 | **Prometheus + Grafana are demo-only (compose profile); analysis never depends on them** | Grafana is impressive live but adds failure modes. Analysis must be reproducible from the raw files alone. | Analysis breaks if the monitoring stack is not running. |
| D16 | **matplotlib scripts generate every figure from `results/processed/`; notebooks are never the source of truth** | `make figures` regenerates all charts deterministically. | Hand-made charts cannot be reproduced. |
| D17 | **Slides in Marp (Markdown) referencing the generated PNG/SVG files** | Slides rebuild when figures change; the deck is versioned in git. | Manual slide editing drifts from the data. |
| D18 | **Python 3.15.2 (`python:3.15.2-slim-trixie`) with `uv` lockfile** | Latest stable. All pinned dependencies resolve to prebuilt wheels for Python 3.15 on both linux/arm64 (Apple Silicon Docker) and linux/amd64 (checked on 21 Nov 2026). `uv.lock` pins every transitive dependency. | Unpinned deps = irreproducible builds. |
| D19 | **Pin RabbitMQ and every image to an exact tag and record the image digest per run** | Reproducibility. | Silent upgrades change results. |
| D20 | **No Kubernetes; scope excludes streams, shovel, federation, MQTT, AMQP 1.0** | The student has no Kubernetes experience; none of these help answer the four objectives. | Scope creep consumes the 17 days. |
| D21 | **Message = binary header (36 bytes) + zero-cost padding to the target size** | Cheap to encode/decode; carries identity and timestamps; size is exactly controllable. Schema in §2.3. | Text/JSON bodies add CPU cost and variable size. |
| D22 | **Reliability is accounted per message `(producer_id, seq)`, judged only after the drain** | Judging before the drain mislabels a backlog as loss. | False "loss" in overload and failure runs. |
| D23 | **One management-API sampler at 1 Hz (with `collect_statistics_interval = 1000`) + Docker container stats** | The default statistics interval is slower than 1 Hz; without the setting, queue-depth series would be stair-stepped. | Queue-depth plots that cannot show a backlog draining. |
| D24 | **No seaborn, no pandas-heavy notebooks, no uvloop** | Fewer dependencies; stdlib asyncio is enough if processes are scaled (§7.5). | Extra wheels/risks on Python 3.15 for no measurable gain. |

### 1.1 Non-negotiables (checklist the agent re-reads before each phase)

- [ ] Open-loop pacing, `t_intended` and `t_send` both recorded.
- [ ] Explicit reconnect loop, 250 ms retry, no `connect_robust`.
- [ ] `time.monotonic_ns()` only; all clients inside the Docker VM.
- [ ] Wipe-and-recreate the broker before every run.
- [ ] Reliability judged after the drain; "unknown" is never counted as "lost".
- [ ] Percentiles are nearest-rank and computed per run, then aggregated by median (or pooled raw samples for CDFs); never averaged.
- [ ] Every run writes `meta.json`; every failed run is kept and explained.
- [ ] PerfTest cross-check passes (§7.3) before any experiment result is used in the slides.
- [ ] Every figure caption states "relative comparison on a single laptop; not absolute performance".

---

## 2. Complete file-by-file specification

### 2.1 Project tree (create exactly this)

```
rabbitmq-eval/
├── README.md
├── Makefile
├── .env.example                      # resource knobs; `make init` copies it to .env
├── .gitignore                        # .env, results/raw/, __pycache__/, .pytest_cache/, slides/deck.pdf
├── pyproject.toml
├── uv.lock
├── docker/
│   ├── versions.env                  # every pinned image tag / tool version (§3.1)
│   ├── bench.Dockerfile
│   └── rabbitmq/
│       ├── enabled_plugins           # [rabbitmq_management,rabbitmq_prometheus].
│       ├── 90-bench-base.conf        # settings common to single and cluster
│       └── 91-bench-cluster.conf     # classic_config peer discovery (cluster only)
├── compose/
│   ├── base.yaml                     # bench container, network, volumes
│   ├── single.yaml                   # rabbit1 only
│   ├── cluster.yaml                  # rabbit1..rabbit3
│   ├── toxiproxy.yaml                # toxiproxy service (used by E8)
│   └── monitoring.yaml               # prometheus + grafana (demo only)
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
│       ├── provisioning/datasources/prometheus.yml
│       ├── provisioning/dashboards/dashboards.yml
│       └── dashboards/               # downloaded official JSON + rmqeval-demo.json
├── experiments/
│   ├── smoke_single.yaml             smoke_cluster3.yaml          calibrate_single.yaml
│   ├── e1_peak_throughput_single.yaml    e1_peak_throughput_cluster3.yaml
│   ├── e2_latency_vs_load_single.yaml    e2_latency_vs_load_cluster3.yaml
│   ├── e3_burst_overload_single.yaml     e3_concurrency_single.yaml     e3_disk_alarm_single.yaml
│   ├── e4_client_settings_single.yaml            # stretch
│   ├── e5_broker_crash_single.yaml               # F1 (core)
│   ├── e5b_graceful_restart_single.yaml          # F2 (stretch)
│   ├── e6_leader_kill_cluster3.yaml              # F3 (core)
│   ├── e6_quorum_loss_cluster3.yaml              # F5 (core)
│   ├── e6b_follower_kill_cluster3.yaml           # F4 (stretch)
│   ├── e7_consumer_crash_single.yaml             # F6 (core)
│   ├── e8_network_faults_single.yaml             # F8 (stretch)
│   ├── e8_partition_cluster3.yaml                # F9 (stretch)
│   └── demo_failover_cluster3.yaml
├── src/rmqbench/
│   ├── __init__.py                   # __version__ = "1.0.0"
│   ├── cli.py                        # Typer app, entry point `rmqbench`
│   ├── env.py                        # RuntimeEnv from environment variables
│   ├── spec.py                       # Pydantic experiment-spec models, grid expansion
│   ├── plan.py                       # randomized-block run plan, resume logic
│   ├── runner.py                     # batch execution over plans
│   ├── orchestrator.py               # lifecycle of ONE run
│   ├── environment.py                # reset / wait / declare / verify the broker environment
│   ├── perftest.py                   # PerfTest runner + output parser
│   ├── workload/
│   │   ├── codec.py                  # message header encode/decode
│   │   ├── pacing.py                 # RateProfile, Pacer
│   │   ├── link.py                   # AmqpLink: explicit connect/reconnect loop
│   │   ├── logs.py                   # PublishLog, DeliveryLog (array-based) -> Parquet
│   │   ├── stats.py                  # per-second worker stats (CPU, loop lag, in-flight)
│   │   ├── control.py                # WorkerControl (multiprocessing primitives)
│   │   ├── producer.py               # producer worker
│   │   └── consumer.py               # consumer worker
│   ├── faults/
│   │   ├── injector.py               # FaultInjector (Docker SDK actions)
│   │   ├── toxiproxy.py              # ToxiproxyClient (REST)
│   │   └── queue_info.py             # queue type/leader/members lookup
│   ├── collect/
│   │   ├── events.py                 # EventLog (JSONL)
│   │   ├── sampler.py                # 1 Hz management-API + container-stats sampler
│   │   └── meta.py                   # meta.json builder
│   ├── metrics/
│   │   ├── load.py                   # RunData loader
│   │   ├── throughput.py  latency.py  reliability.py  recovery.py
│   │   ├── flags.py                  # client_limited, validity rules
│   │   └── aggregate.py              # runs.csv, configs.csv, recovery.csv, reliability.csv
│   ├── plots/
│   │   ├── style.py                  # palette, rcParams, caption helper
│   │   ├── registry.py               # figure id -> function
│   │   └── fig_*.py                  # one module per figure family (§6.4)
│   └── tools/
│       ├── clock_probe.py            # check-clock helper
│       └── demo.py                   # live dashboard + replay (rich)
├── scripts/
│   ├── doctor_host.sh   overnight.sh   archive_raw.sh   fetch_dashboards.sh
├── tests/
│   ├── unit/        (test_codec, test_pacing, test_spec, test_plan, test_throughput,
│   │                 test_latency, test_reliability, test_recovery, test_flags, test_aggregate, test_perftest_parser)
│   ├── integration/ (test_smoke_single, test_smoke_cluster)   # marked `integration`
│   └── fixtures/    (perftest_2.26.0_sample.txt, synthetic_run_*.py)
├── results/                          # raw/ processed/ figures/ logs/ demo/ + calibration.json
├── slides/   deck.md  theme.css  assets/
└── docs/     DEVIATIONS.md  WORKLOG.md  THREATS_TO_VALIDITY.md  RUN_FAILURE_PLAYBOOK.md  evidence/
```

### 2.2 Purpose of non-code files

| File | Purpose |
|---|---|
| `Makefile` | The only interface the user types. Targets are defined in §3.5. |
| `.env.example` / `.env` | Resource knobs: `BROKER_CPUS=1.5`, `BROKER_MEM=2g`, `BENCH_CPUS=3`, `BENCH_MEM=3g`, `RATE_SCALE=1.0`. `.env` is git-ignored. |
| `docker/versions.env` | The single source of truth for pinned versions (§3.1). Committed. |
| `docker/rabbitmq/*.conf` | Broker configuration (§3.3). |
| `experiments/*.yaml` | Experiment specs (schema in §4.1). |
| `README.md` | Quickstart, `make reproduce`, directory map, threats to validity (copy of `docs/THREATS_TO_VALIDITY.md` summary). |
| `docs/THREATS_TO_VALIDITY.md` | Items from §7.6 written as prose, referenced by the slides. |
| `docs/RUN_FAILURE_PLAYBOOK.md` | The table in §7.7, expanded with commands. |
| `docs/DEVIATIONS.md` | Every departure from this plan. Starts with a header only. |

### 2.3 Message schema (exact)

Body = 36-byte big-endian header followed by padding. `struct.Struct(">4sBBHQQQI")`, `HEADER_SIZE = 36`.

| Offset | Size | Field | Type | Meaning |
|---|---|---|---|---|
| 0 | 4 | `magic` | bytes | `b"RMQB"` |
| 4 | 1 | `version` | uint8 | `1` |
| 5 | 1 | `flags` | uint8 | `0` (reserved) |
| 6 | 2 | `producer_id` | uint16 | 0-based producer index |
| 8 | 8 | `seq` | uint64 | per-producer counter, starts at 0, increments **only when a publish is attempted** (schedule slots skipped during an outage get no seq) |
| 16 | 8 | `t_send_ns` | uint64 | `time.monotonic_ns()` taken immediately before calling `exchange.publish` |
| 24 | 8 | `t_intended_ns` | uint64 | scheduled send time from the pacer |
| 32 | 4 | `run_tag` | uint32 | `zlib.crc32(run_id.encode())`; consumers reject messages with a different tag (counted as `unexpected`) |
| 36 | `size−36` | padding | bytes | `random.Random(seed).randbytes(size − 36)`, generated once per process |

- Allowed `size_bytes`: ≥ 64 (the experiment grid uses 128, 1024, 16384, 131072).
- AMQP properties: `delivery_mode = 2` (persistent) or `1` (transient); nothing else set (no `message_id`, headers, timestamp, `content_type`) to keep per-message CPU low.
- Routing key = queue name.

### 2.4 Topology, publisher-confirm flow, consumer acknowledgement

**Topology** (declared by `BrokerEnvironment.declare_topology`, through a connection to `queue.home_node`, after every environment reset):

| Object | Name | Properties |
|---|---|---|
| vhost | `/` | default; user `bench` / `bench` (created by `RABBITMQ_DEFAULT_USER/PASS`) |
| exchange | `bench.x` | `direct`, durable |
| queue(s) | `bench.q.0` … `bench.q.{N-1}` (`N = queue.count`, default 1) | **always `durable=True`** (transient *queues* are a deprecated feature in 4.x; "transient" in this project means `delivery_mode=1` *messages* in a durable classic queue) |
| bindings | `bench.x → bench.q.i` | routing key = `bench.q.i` |

Queue arguments:

| Type | `arguments` |
|---|---|
| classic | `{"x-queue-type": "classic"}` |
| quorum | `{"x-queue-type": "quorum", "x-delivery-limit": 20, "x-quorum-initial-group-size": <1 for single, 3 for cluster3>, "x-queue-leader-locator": "client-local"}` |

Producer *p* publishes to `bench.q.(p mod N)`; consumer *c* consumes from `bench.q.(c mod N)` (competing consumers when several share a queue).

After declaring, `queue_info()` must confirm: `type` matches the spec; the leader (quorum) or `node` (classic) equals `queue.home_node`; for quorum on `cluster3` the `members` list has 3 entries. If any check fails the run is aborted with status `env_mismatch` (not retried silently).

**Publisher-confirm flow (producer worker)** — `confirms: true`:

1. Open a channel with `publisher_confirms=True`, `on_return_raises=True`. Publish with `mandatory=True`.
2. The pacer yields intended times. For each slot whose intended time ≤ now: acquire `asyncio.Semaphore(max_inflight)` (time spent waiting is recorded as `blocked_ns`), assign `seq`, take `t_send_ns = monotonic_ns()`, spawn a task:
   ```
   try:  await exchange.publish(msg, routing_key, timeout=confirm_timeout_s)   # returns on Basic.Ack
         outcome = ACKED; t_confirm = monotonic_ns()
   except aio_pika.exceptions.DeliveryError:   outcome = NACKED; t_confirm = monotonic_ns()   # Basic.Nack/Reject
   except aio_pika.exceptions.PublishError:    outcome = RETURNED (unroutable)               # run is flagged `returned_messages`
   except BaseException (timeout, connection/channel closed, cancelled): outcome = UNKNOWN; t_confirm = 0
   finally: release semaphore; write the row to PublishLog
   ```
3. Outcome codes in the log: `1=ACKED, 2=NACKED, 3=UNKNOWN, 4=UNCONFIRMED (confirms disabled), 5=RETURNED`.
4. `confirms: false`: channel opened with `publisher_confirms=False`; every row gets outcome `4`; there is no in-flight limit.
5. **Connection loss:** `AmqpLink` (§2.6) marks the producer `DOWN`, emits `connection_lost`, cancels nothing explicitly (pending publishes resolve as `UNKNOWN`). While `DOWN` the pacer **does not send and does not assign seq**; when the link is `UP` again it resets its schedule to "now" (no catch-up burst) and records `skipped_slots` (number of schedule slots that elapsed while `DOWN`). Then it emits `connection_restored`.
6. A publish is never retried by the harness (a retry would manufacture duplicates and hide the broker's behaviour).

**Consumer acknowledgement flow:**

1. Open a channel, `set_qos(prefetch_count=prefetch)`, `queue.consume(callback, no_ack=(ack == "auto"))`.
2. Callback, in this exact order: `t_recv_ns = monotonic_ns()` → decode header (reject on bad magic/run_tag → `unexpected += 1`) → append `(consumer_id, producer_id, seq, t_send_ns, t_recv_ns, redelivered)` to `DeliveryLog` → optional `await asyncio.sleep(processing_ms/1000)` (unless the drain-speed-up flag is set) → if manual ack: `await message.ack()`.
3. **Record first, ack second** — a consumer that crashes between the two produces exactly the duplicate that F6 must observe.
4. Ack failures during an outage are caught (`ChannelInvalidStateError`, `ConnectionClosed`, `AMQPError`), counted in `ack_failed`, and never retried.
5. On reconnect the consumer re-opens the channel, re-applies `set_qos` and re-consumes.

### 2.5 Process model

- Orchestrator = main process of `rmqbench run`. Workers (`producer`, `consumer`) are separate OS processes created with `multiprocessing.get_context("spawn")` (explicit: Python 3.14+ defaults to `forkserver` on Linux). Each worker runs its own `asyncio` loop.
- `WorkerControl` (dataclass of multiprocessing primitives, created by the orchestrator and passed to every worker):

| Field | Type | Meaning |
|---|---|---|
| `t_start_ns` | `Value('q')` | common start instant (monotonic ns), set to *now + 2 s* after all workers report `worker_ready` |
| `producers_stop_at_ns` | `Value('q')` | when producers stop (initially `t_start + warmup + duration` or, for fault runs, set to `t_fault + post_fault_s` at the moment the fault fires) |
| `stop_event` | `Event` | consumers exit after the drain |
| `drain_event` | `Event` | set when producers have finished: consumers drop `processing_ms` to 0 |
| `crash_events` | list of `Event`, one per consumer | `kill_consumer` fault (§4.4) |

- Startup order: consumers first, then producers; the orchestrator waits for one `worker_ready` event per worker (timeout 30 s) before setting `t_start_ns`.
- **Crash injection for consumers:** when its `crash_event` fires, a consumer **flushes its DeliveryLog part** (`consumer-<n>.part<k>.parquet`), emits `crash_injected`, then calls `os._exit(137)` *without* closing the AMQP connection (the kernel closes the socket; the broker requeues unacked messages). A later `start_consumer` fault step makes the orchestrator spawn a replacement consumer process with the same `consumer_id` and `part = k+1`.

### 2.6 Module specifications

Notation: `->` is the return type. All functions have type hints and docstrings. "Calls" lists the modules each module depends on.

#### `env.py`
```python
@dataclass(frozen=True)
class RuntimeEnv:
    topology: Literal["single", "cluster3"]   # from RMQ_TOPOLOGY
    nodes: list[str]                          # ["rabbit1"] | ["rabbit1","rabbit2","rabbit3"]
    network: str                              # "rmqeval_default"
    amqp_user: str; amqp_pass: str; vhost: str
    bench_cpus: float; broker_cpus: float; broker_mem: str
    rate_scale: float                         # RATE_SCALE
    images: dict[str, str]                    # name -> tag from env vars
    results_dir: Path                         # /app/results
def load_runtime_env() -> RuntimeEnv          # raises RuntimeError naming the missing variable
def amqp_endpoint(node: str, via_proxy: bool = False) -> tuple[str, int]   # ("rabbit1", 5672) or ("toxiproxy", 25671)
def mgmt_base_url(node: str) -> str           # "http://rabbit1:15672"
```

#### `spec.py` (Pydantic v2, every model `model_config = ConfigDict(extra="forbid")`)
```python
class QueueSpec; ExchangeSpec; WorkloadSpec; PhasesSpec; FaultStep; FaultSpec
class PerfTestSpec; SustainSpec; ExperimentSpec   # fields: §4.1
class RunConfig(BaseModel):          # ONE fully resolved configuration (no grid left)
    experiment: str; label: str; config_id: str   # config_id = first 8 hex of sha1(canonical_json(resolved fields))
    ... all resolved fields ...
def load_spec(path: Path) -> ExperimentSpec            # YAML -> validated model; unknown keys are an error
def expand_grid(spec: ExperimentSpec, rate_scale: float = 1.0) -> list[RunConfig]
        # cartesian product of spec.grid, minus spec.exclude; applies rate_scale to workload.rate_total
def validate_spec(spec: ExperimentSpec, env: RuntimeEnv | None) -> list[str]   # returns error strings; empty = valid
```
Validation rules (each has a unit test): `quorum` + `persistent=false` is an error; `fault` present ⇒ `phases.pre_fault_s` and `post_fault_s` required and `duration_s` forbidden; no fault ⇒ `duration_s` required; fault steps referencing `rabbit2/rabbit3` on `topology=single` is an error; `rate_total` must be ≥ `producers`; `producers + consumers + 1 > bench_cpus` yields a **warning** (recorded as flag `cpu_oversubscribed`), not an error; `size_bytes ≥ 64`; `confirms=false` ⇒ `max_inflight` ignored; any `rate_total` above the calibration cap (§7.5) is an error unless `allow_client_limited: true`.

#### `plan.py`
```python
@dataclass(frozen=True)
class RunItem: run_id: str; experiment: str; config: RunConfig; rep: int; order: int
def build_plan(spec: ExperimentSpec, env: RuntimeEnv, reps: int | None = None) -> list[RunItem]
        # randomized complete block: for rep in 1..R: shuffle(configs) with random.Random(spec.seed + rep)
        # run_id = f"{experiment}__{config_id}__r{rep:02d}"
def write_plan(plan: list[RunItem], out_dir: Path) -> None   # results/raw/<exp>/plan.json
def pending_items(plan: list[RunItem], results_dir: Path) -> list[RunItem]
        # an item is done iff results/raw/<exp>/<config_id>/rep<k>/run_complete.json exists
```

#### `environment.py`
```python
class BrokerEnvironment:
    def __init__(self, env: RuntimeEnv, docker_client: docker.DockerClient, events: EventLog): ...
    def reset(self) -> dict[str, float]
        # 1 stop all broker containers (timeout 30 s; if still running: kill) 2 wipe each data volume with a throwaway
        # container (bench image, `rm -rf /data/* /data/.[!.]*`, volume rmqeval_<node>_data mounted at /data)
        # 3 start rabbit1, wait healthy 4 start remaining nodes in order 5 wait until /api/nodes lists len(nodes) running nodes
        # returns phase timings in seconds {"stop":…, "wipe":…, "start":…, "cluster":…}
    def wait_ready(self, timeout_s: int = 120) -> None
    def declare_topology(self, cfg: RunConfig) -> dict    # §2.4; returns queue_info per queue; raises EnvMismatch
    def ctl(self, node: str, *args: str) -> str            # container.exec_run(["rabbitmqctl", *args]); raises on nonzero exit
    def image_digests(self) -> dict[str, str]              # {"rabbitmq": "sha256:…", ...} via docker image inspect
    def versions(self) -> dict[str, str]                   # rabbitmq + erlang versions from /api/overview
```

#### `faults/injector.py`
```python
class FaultInjector:
    def __init__(self, env: RuntimeEnv, docker_client, events: EventLog, benv: BrokerEnvironment,
                 toxiproxy: ToxiproxyClient | None, control: WorkerControl | None,
                 spawn_consumer: Callable[[int], None] | None): ...
    def resolve_target(self, target: str, cfg: RunConfig) -> str
        # "leader" -> queue leader node via queue_info() (resolved ONCE at the first step and cached for the run);
        # "home" -> cfg.queue.home_node;
        # "node:<name>" or a bare node name -> itself
    def execute(self, step: FaultStep, cfg: RunConfig) -> StepResult   # StepResult(t_before_ns, t_after_ns, ok, detail)
```
Supported `action` values and exact implementation:

| action | Implementation |
|---|---|
| `kill` | `container.kill(signal="SIGKILL")` |
| `stop` | `container.stop(timeout=60)` (graceful, SIGTERM) |
| `start` | `container.start()` (the data volume is **not** wiped) |
| `pause` / `unpause` | `container.pause()` / `container.unpause()` |
| `network_disconnect` / `network_connect` | `network.disconnect(container)` / `network.connect(container, aliases=[node])` on `env.network` |
| `toxic_add` / `toxic_remove` | `ToxiproxyClient.add_toxic(...)` / `.remove_toxic(...)` |
| `set_disk_free_limit` | `benv.ctl(node, "set_disk_free_limit", value)` where `value` is bytes (a number larger than the free disk triggers the alarm) or a unit string (`"50MB"` to clear it) |
| `kill_consumer` | `control.crash_events[consumer_idx].set()` |
| `start_consumer` | calls `spawn_consumer(consumer_idx)` (a callback supplied by the orchestrator) |

Every step logs two events (`fault_step` with `t_before_ns`, `t_after_ns`, `action`, `target`, `ok`). The **fault instant** `t_fault_ns` is the `t_before_ns` of the first step.

#### `faults/toxiproxy.py`
`ToxiproxyClient(base_url="http://toxiproxy:8474")` using `httpx`: `ensure_proxies(nodes)` creates `{name: "rabbit1", listen: "0.0.0.0:25671", upstream: "rabbit1:5672"}` (and 25672, 25673 for rabbit2/3), `add_toxic(proxy, name, type, stream, attributes, toxicity=1.0)` → `POST /proxies/{proxy}/toxics`, `remove_toxic(proxy, name)` → `DELETE /proxies/{proxy}/toxics/{name}`, `reset()` → `POST /reset`.

#### `faults/queue_info.py`
```python
@dataclass(frozen=True)
class QueueInfo: name: str; type: str; leader_or_node: str; members: list[str]; online: list[str]; messages_ready: int; messages_unacked: int
def queue_info(env: RuntimeEnv, queue: str, via_node: str | None = None) -> QueueInfo
        # GET /api/queues/%2F/<queue> ; quorum: "leader" and "members"/"online"; classic: "node".
        # fallback if "leader" is absent: `rabbitmqctl list_queues name type leader --formatter json` via exec
```

#### `collect/events.py`
```python
class EventLog:
    def __init__(self, path: Path, src: str): ...           # opens in append mode, line-buffered
    def emit(self, event: str, **data) -> int               # writes {"t_ns":…, "src":…, "event":…, "data":{…}}; returns t_ns
def read_events(paths: list[Path]) -> list[dict]            # merged and sorted by t_ns
```
Event names (closed list; unit-tested): `run_start, env_reset_start, env_reset_done, topology_declared, worker_ready, t_start, warmup_end, fault_step, t_fault, connection_lost, connection_restored, crash_injected, producers_stop, drain_start, drain_done, run_end, run_failed`.

#### `collect/sampler.py`
```python
class Sampler:
    def __init__(self, env: RuntimeEnv, docker_client, out_dir: Path, queues: list[str], interval_s: float = 1.0): ...
    async def start(self) -> None   # asyncio task polling the management API of every RUNNING node + one thread per container for Docker stats
    async def stop(self) -> None    # flushes and closes the CSVs
```
Writes the three CSVs defined in §6.1. Management API errors (a killed node) are expected: write a row with `ok=false`, never raise.

#### `collect/meta.py`
`collect_meta(cfg: RunConfig, env: RuntimeEnv, benv: BrokerEnvironment, run_id: str) -> dict` (fields in §4.6) and `finalize_meta(meta: dict, *, status, flags, drain_status, t_marks: dict) -> dict`.

#### `workload/codec.py`
```python
HEADER = struct.Struct(">4sBBHQQQI"); HEADER_SIZE = 36; MAGIC = b"RMQB"; VERSION = 1
class Header(NamedTuple): run_tag: int; producer_id: int; seq: int; t_send_ns: int; t_intended_ns: int
def run_tag_of(run_id: str) -> int
def make_padding(size_bytes: int, seed: int) -> bytes                       # size_bytes − 36 bytes
def encode(padding: bytes, run_tag: int, producer_id: int, seq: int, t_send_ns: int, t_intended_ns: int) -> bytes
def decode(body: bytes) -> Header                                           # raises ValueError on bad magic/version/short body
```

#### `workload/pacing.py`
```python
class RateProfile:                       # rate (msg/s, per producer) as a function of seconds since the measured-run start
    @staticmethod
    def from_workload(w: WorkloadSpec, n_producers: int) -> "RateProfile"
    def rate_at(self, t_rel_s: float) -> float
        # steady: rate_total / producers ; burst: x factor during [burst.at_s, burst.at_s + burst.duration_s) ;
        # ramp: linear from ramp.from_rate to ramp.to_rate over ramp.duration_s
class Pacer:
    def __init__(self, profile: RateProfile, t_zero_ns: int): ...
    def due(self, now_ns: int) -> list[int]      # intended times <= now_ns not yet issued; advances the schedule by 1/rate_at(t) each
    def next_wakeup_ns(self) -> int              # when the next slot is due
    def skip_to(self, now_ns: int) -> int        # used after an outage: drop elapsed slots, return how many were dropped
```
`t_rel` is measured from `t_start_ns` (so the warm-up is part of the profile; burst `at_s` is relative to the start of the measured window: the profile adds `warmup_s` internally).

#### `workload/link.py`
```python
class AmqpLink:
    def __init__(self, role: str, endpoints: list[tuple[str, int]], user: str, password: str,
                 heartbeat_s: int, retry_interval_s: float, events: EventLog): ...
    async def connect_forever(self, on_up: Callable[[aio_pika.abc.AbstractConnection], Awaitable[None]],
                              stop: asyncio.Event) -> None
        # loop: try endpoints round-robin starting at the preferred one (aio_pika.connect, NOT connect_robust,
        # timeout=2 s); on success call on_up(connection) and emit connection_restored (not on the first connect);
        # attach a close callback that sets state DOWN and emits connection_lost; wait until the connection closes;
        # then sleep retry_interval_s (0.25) and repeat.
    state: Literal["UP", "DOWN"]
```
`heartbeat_s` is passed in the URL query (`?heartbeat=5`) so a paused (hung) broker is detected in ≈ 2×5 s.

#### `workload/logs.py`
```python
class PublishLog:      # array('H') producer_id, array('Q') seq, array('q') t_intended/t_send/t_confirm, array('B') outcome
    def append(self, seq, t_intended_ns, t_send_ns, t_confirm_ns, outcome) -> None
    def to_parquet(self, path: Path) -> None      # zstd; schema in §6.1
class DeliveryLog:     # array('H') consumer_id, 'H' producer_id, 'Q' seq, 'q' t_send, 'q' t_recv, 'B' redelivered
    def append(...) -> None
    def to_parquet(self, path: Path) -> None
```

#### `workload/stats.py`
`WorkerStats(role, idx, out_path)` runs two asyncio tasks: (1) loop-lag probe: `await asyncio.sleep(0.01)` repeatedly, lag = actual − 0.01 s, keeps the per-second max and p99; (2) 1 Hz writer of `worker_stats-<role><idx>.csv` (columns in §6.1): `cpu_pct = Δtime.process_time()/Δwall×100`, `inflight`, `sent`, `acked`, `nacked`, `unknown`, `blocked_ms`, `pacer_lag_ms_max`, `loop_lag_ms_p99`, `skipped_slots`, `link_state`.

#### `workload/producer.py` / `consumer.py`
```python
@dataclass(frozen=True)
class ProducerConfig:  run_id: str; producer_id: int; endpoints: list[tuple[str,int]]; queue_names: list[str]
                       profile: RateProfile; size_bytes: int; padding_seed: int; confirms: bool; persistent: bool
                       max_inflight: int; confirm_timeout_s: float; heartbeat_s: int; out_dir: Path
async def producer_main(cfg: ProducerConfig, ctl: WorkerControl) -> None
def run_producer(cfg: ProducerConfig, ctl: WorkerControl) -> None      # asyncio.run(producer_main(...)); spawn target

@dataclass(frozen=True)
class ConsumerConfig:  run_id: str; consumer_id: int; part: int; endpoints: list[tuple[str,int]]; queue_name: str
                       prefetch: int; ack: Literal["manual","auto"]; processing_ms: float; heartbeat_s: int; out_dir: Path
async def consumer_main(cfg: ConsumerConfig, ctl: WorkerControl) -> None
def run_consumer(cfg: ConsumerConfig, ctl: WorkerControl) -> None
```
Worker exit protocol: producers stop at `producers_stop_at_ns`, `await` every pending publish (bounded by `confirm_timeout_s`), write `producer-<n>.parquet`, emit `worker_done` with counters; consumers exit when `stop_event` is set, write `consumer-<n>.part<k>.parquet`.

#### `orchestrator.py` — `RunOrchestrator.run_one(item) -> RunResult`

Exact lifecycle (each step emits the named event):
1. Create `results/raw/<exp>/<config_id>/rep<k>/`; open `EventLog`; emit `run_start`.
2. `benv.reset()` → `env_reset_start/done`; `benv.declare_topology(cfg)` → `topology_declared`.
3. If `cfg.tool == "perftest"` → delegate to `perftest.run_perftest(cfg, run_dir)` and go to step 9.
4. Start `Sampler`; start consumers; start producers (after `worker_ready` from all); set `t_start_ns = now + 2 s` → `t_start`.
5. Wait until `t_start + warmup_s` → `warmup_end`.
6. Steady run: set `producers_stop_at_ns = t_start + warmup_s + duration_s`. Fault run: wait until `t_start + warmup_s + pre_fault_s` (or ENTER when `trigger: manual`, with `at_s` as fallback), then execute each `FaultStep` at its offset (`at_s` from the fault instant) via `FaultInjector`, set `producers_stop_at_ns = t_fault + post_fault_s` at the moment the first step runs → `t_fault`.
7. Wait for producers to exit → `producers_stop`; set `drain_event` → `drain_start`.
8. **Drain** (§5.4): poll `queue_info` every 1 s until `messages_ready + messages_unacked == 0` for 3 consecutive polls **and** no delivery for 3 s, or `drain_timeout_s` elapses → `drain_done` with `drain_status ∈ {"complete","timeout"}`. Set `stop_event`; join consumers (timeout 20 s, then terminate and mark `worker_hung`).
9. Stop the sampler; save the last 2000 log lines of every broker container to `broker-<node>.log`; assemble and write `meta.json`; write `run_complete.json` (`{"status": …, "flags": […]}`) **last**; emit `run_end`. After `cooldown_s` seconds of sleep (default 10), return.
10. Any unhandled exception: emit `run_failed` with the traceback, write `run_complete.json` with `status: "failed"`, keep the directory, re-raise nothing (the batch continues) — and the batch runner prints the failure in red at the end (§7.7).

#### `runner.py`
```python
def run_batch(spec_paths: list[Path], reps: int | None = None, retry_failed: bool = False,
              only: str | None = None, dry_run: bool = False) -> BatchSummary
```
Builds plans, filters `pending_items`, runs them sequentially, prints an ETA table, and appends to `results/logs/batch_<utc>.log`. `retry_failed=True` renames each failed run directory to `<dir>.failed-<n>` first. A topology mismatch between a spec and `RMQ_TOPOLOGY` stops the batch with the message "run `make up-cluster`".

#### `perftest.py`
```python
def build_perftest_args(cfg: RunConfig, env: RuntimeEnv) -> list[str]
def run_perftest(cfg: RunConfig, run_dir: Path) -> PerfTestResult
        # docker SDK: client.containers.run(image, command=args, network=env.network, remove=True,
        # nano_cpus=int(env.bench_cpus*1e9), mem_limit="2g", name=f"perftest-{run_id}"), writes perftest_stdout.txt
def parse_perftest_output(text: str) -> pd.DataFrame
        # columns: t_s, send_rate, recv_rate, lat_min_us, lat_median_us, lat_p75_us, lat_p95_us, lat_p99_us
```
Flag semantics (verify each with `--help` on the pinned image before use; intended meaning): `--uri amqp://bench:bench@rabbit1`, `-x/-y` producers/consumers, `-s` message size, `-z` run time (s), `-r` rate limit per producer, `-q` consumer prefetch, `-c` max pending confirms, `-f persistent`, `-u` queue name, `--quorum-queue`, `-qa x-queue-type=classic`, `-ad false` (no auto-delete), `-a` auto-ack, `--id`. **The parser must be written against a real captured output** saved as `tests/fixtures/perftest_2.26.0_sample.txt` (PerfTest changed its console output in 2.20); if a CSV/metrics option exists in the pinned version, prefer it, otherwise parse the per-second console lines.

#### `metrics/*` (full semantics in §5)
```python
# load.py
@dataclass
class RunData: run_id: str; meta: dict; events: pd.DataFrame; pub: pd.DataFrame; deliv: pd.DataFrame
               queue: pd.DataFrame; node: pd.DataFrame; container: pd.DataFrame; workers: pd.DataFrame
def load_run(run_dir: Path) -> RunData
# throughput.py
def bin_rates(run: RunData) -> pd.DataFrame            # per-second: offered, published, consumed, consumed_all  (index = second since t_start)
def steady_throughput(run: RunData) -> dict            # offered/published/consumed means over the measured window
def is_sustainable(run: RunData, sustain: SustainSpec) -> tuple[bool, dict]
def peak_sustainable(config_rows: pd.DataFrame, sustain: SustainSpec) -> pd.DataFrame
# latency.py
def percentile_nearest_rank(values: np.ndarray, p: float) -> float | None
def latency_stats(run: RunData) -> dict                # p50, p95, p99, p999, max, co_p99, confirm_p50, confirm_p99, n
def pooled_cdf(runs: list[RunData], n_points: int = 2000) -> pd.DataFrame
# reliability.py
def account(run: RunData) -> dict                      # all buckets of §5.3
# recovery.py
def compute_recovery(run: RunData) -> dict | None      # None when the run has no fault
# flags.py
def run_flags(run: RunData) -> list[str]               # client_limited, bench_cpu_saturated, drain_incomplete, ...
def is_valid(flags: list[str]) -> bool
# aggregate.py
def build_runs_table(raw_root: Path) -> pd.DataFrame   # -> results/processed/runs.csv
def aggregate_configs(runs: pd.DataFrame) -> pd.DataFrame   # -> configs.csv (median/min/max over valid reps)
```

#### `plots/*` — see §6.4. `style.py` exposes `PALETTE`, `apply_style()`, `caption(fig, text)`, `save(fig, name)` (writes PNG at 200 dpi and SVG).

#### `cli.py` (Typer) — commands

| Command | Behaviour |
|---|---|
| `rmqbench doctor` | In-container checks of §3.6 (Docker socket, broker reachable, versions, clock, mgmt API at 1 Hz) |
| `rmqbench validate-spec PATH...` | Load + `validate_spec`; print resolved config count and estimated runtime |
| `rmqbench plan PATH` | Print the randomized plan (order, run_id, label) without running |
| `rmqbench run PATH... [--reps N] [--only LABEL] [--retry-failed --note TEXT] [--dry-run]` | `run_batch`; `--retry-failed` is refused without `--note` (§7.7) |
| `rmqbench calibrate` | §7.5; writes `results/calibration.json` |
| `rmqbench analyze` | Raw → `results/processed/*.csv` (§6.2) |
| `rmqbench figures [--only ID]` | Processed → `results/figures/*` (§6.4) |
| `rmqbench demo PATH` / `rmqbench demo-replay RUN_DIR` | §6.7 |

---

## 3. Exact environment

### 3.1 Version pins (verified 21 November 2026)

Put these in `docker/versions.env` (committed). If any `docker pull` in `make verify-images` fails because a tag does not exist, take the nearest lower published tag, record it in `docs/DEVIATIONS.md`, and update this file — never switch to `latest`.

| Component | Pin | How it was verified |
|---|---|---|
| RabbitMQ | **4.4.1** — `rabbitmq:4.4.1-management` (Ubuntu variant, **Erlang/OTP 29.1.2** inside) | `docker-library/official-images` lists `4.4.1-management` for amd64 and arm64v8; `docker-library/rabbitmq` `versions.json` lists OTP 29.1.2. 4.4.0 release notes contain no breaking change relevant to this project. |
| PerfTest | **2.26.0** — `pivotalrabbitmq/perf-test:2.26.0` | Latest GitHub release tag `v2.26.0`; the image supports ARM64 (since 2.17). Tag existence is checked by `make verify-images`. |
| Toxiproxy | **2.13.0** — `ghcr.io/shopify/toxiproxy:2.13.0` | Latest GitHub release `v2.13.0` |
| Prometheus | **v3.16.0** — `prom/prometheus:v3.16.0` | Latest GitHub release |
| Grafana | **13.3.1** — `grafana/grafana:13.3.1` | Latest GitHub release `v13.3.1` |
| Marp CLI | **v4.5.1** — `marpteam/marp-cli:v4.5.1` | Latest GitHub release |
| Python | **3.15.2** — `python:3.15.2-slim-trixie` | `docker-library/python` lists 3.15.2 as the latest stable |
| uv | **0.13.9** | PyPI / GitHub latest |
| Docker Compose | whatever Docker Desktop bundles (latest upstream is 5.8.0); **record** `docker compose version` in `meta.json` | n/a |

**Python libraries** (exact; PyPI latest on 21 Nov 2026; `uv lock` pins all transitive dependencies; all resolved to prebuilt wheels for CPython 3.15 on `manylinux aarch64` and `x86_64`):

| Package | Version | Used for |
|---|---|---|
| aio-pika | 10.2.3 (pulls aiormq 7.2.5, pamqp 6.0.0) | AMQP client |
| docker | 7.2.0 | Docker SDK (faults, environment reset, stats, PerfTest container) |
| httpx | 0.28.1 | Management API, Toxiproxy REST |
| numpy | 2.5.5 | percentiles, binning |
| pandas | 3.1.1 | tables |
| pyarrow | 26.0.1 | Parquet |
| matplotlib | 3.11.2 | all figures |
| pydantic | 2.14.4 | experiment specs |
| PyYAML | 6.0.4 | spec loading |
| typer | 0.29.2 | CLI |
| rich | 15.0.0 | live demo dashboard |
| pytest / pytest-asyncio / ruff (dev) | 9.2.0 / 1.5.0 / 0.17.6 | tests, lint |

Deliberately **not** used: seaborn, uvloop, orjson, scipy, pydantic-settings, Jupyter.

### 3.2 `docker/versions.env`

```
RABBITMQ_IMAGE=rabbitmq:4.4.1-management
PERFTEST_IMAGE=pivotalrabbitmq/perf-test:2.26.0
TOXIPROXY_IMAGE=ghcr.io/shopify/toxiproxy:2.13.0
PROMETHEUS_IMAGE=prom/prometheus:v3.16.0
GRAFANA_IMAGE=grafana/grafana:13.3.1
MARP_IMAGE=marpteam/marp-cli:v4.5.1
PYTHON_IMAGE=python:3.15.2-slim-trixie
UV_VERSION=0.13.9
```

`.env.example` (copied to `.env` by `make init`; `make doctor` proposes the right preset, §3.4):

```
BROKER_CPUS=1.5
BROKER_MEM=2g
BENCH_CPUS=3
BENCH_MEM=3g
RATE_SCALE=1.0
```

### 3.3 Container build and configuration files

**`pyproject.toml`**

```toml
[project]
name = "rmqbench"
version = "1.0.0"
requires-python = "==3.15.*"
dependencies = [
  "aio-pika==10.2.3", "docker==7.2.0", "httpx==0.28.1", "matplotlib==3.11.2",
  "numpy==2.5.5", "pandas==3.1.1", "pyarrow==26.0.1", "pydantic==2.14.4",
  "PyYAML==6.0.4", "rich==15.0.0", "typer==0.29.2",
]
[dependency-groups]
dev = ["pytest==9.2.0", "pytest-asyncio==1.5.0", "ruff==0.17.6"]
[project.scripts]
rmqbench = "rmqbench.cli:app"
[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
markers = ["integration: needs the running Docker environment"]
addopts = "-m 'not integration'"
[tool.ruff]
line-length = 100
```

Create `src/rmqbench/__main__.py` containing `from rmqbench.cli import app; app()`.

**`docker/bench.Dockerfile`**

```dockerfile
ARG PYTHON_IMAGE=python:3.15.2-slim-trixie
FROM ${PYTHON_IMAGE}
ARG UV_VERSION=0.13.9
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy \
    PATH="/opt/venv/bin:${PATH}" PYTHONPATH=/app/src
RUN pip install --no-cache-dir uv==${UV_VERSION}
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --group dev
RUN printf '#!/bin/sh\nexec python -m rmqbench "$@"\n' > /usr/local/bin/rmqbench \
 && chmod +x /usr/local/bin/rmqbench
CMD ["sleep", "infinity"]
```
(The source tree is bind-mounted, so no rebuild is needed after code edits.)

**`docker/rabbitmq/enabled_plugins`** — exactly: `[rabbitmq_management,rabbitmq_prometheus].`

**`docker/rabbitmq/90-bench-base.conf`**

```
log.console = true
log.console.level = warning
collect_statistics_interval = 1000
disk_free_limit.absolute = 50MB
vm_memory_high_watermark.relative = 0.4
heartbeat = 5
prometheus.tcp.port = 15692
prometheus.return_per_object_metrics = true
```

**`docker/rabbitmq/91-bench-cluster.conf`** (mounted only in `cluster.yaml`)

```
cluster_formation.peer_discovery_backend = classic_config
cluster_formation.classic_config.nodes.1 = rabbit@rabbit1
cluster_formation.classic_config.nodes.2 = rabbit@rabbit2
cluster_formation.classic_config.nodes.3 = rabbit@rabbit3
```

Do **not** add `cluster_partition_handling`: in RabbitMQ 4.3+ Mnesia and the partition-handling strategies were removed and that key is accepted but has no effect (see §10). Khepri (Raft) is the only metadata store.

**`compose/base.yaml`**

```yaml
name: rmqeval
services:
  bench:
    image: rmqeval-bench:local
    build:
      context: .
      dockerfile: docker/bench.Dockerfile
      args: { PYTHON_IMAGE: "${PYTHON_IMAGE}", UV_VERSION: "${UV_VERSION}" }
    container_name: bench
    init: true
    working_dir: /app
    command: ["sleep", "infinity"]
    cpus: "${BENCH_CPUS:-3}"
    mem_limit: "${BENCH_MEM:-3g}"
    environment:
      RMQ_TOPOLOGY: "${RMQ_TOPOLOGY}"
      RMQ_NETWORK: rmqeval_default
      BROKER_CPUS: "${BROKER_CPUS:-1.5}"
      BROKER_MEM: "${BROKER_MEM:-2g}"
      BENCH_CPUS: "${BENCH_CPUS:-3}"
      RATE_SCALE: "${RATE_SCALE:-1.0}"
      RABBITMQ_IMAGE: "${RABBITMQ_IMAGE}"
      PERFTEST_IMAGE: "${PERFTEST_IMAGE}"
      TOXIPROXY_IMAGE: "${TOXIPROXY_IMAGE}"
      PYTHON_IMAGE: "${PYTHON_IMAGE}"
    volumes:
      - ./src:/app/src
      - ./tests:/app/tests
      - ./experiments:/app/experiments:ro
      - ./results:/app/results
      - /var/run/docker.sock:/var/run/docker.sock
```

**`compose/cluster.yaml`** (`single.yaml` is the same with only `rabbit1`, no `91-bench-cluster.conf` mount, and one volume)

```yaml
x-rabbit: &rabbit
  image: "${RABBITMQ_IMAGE}"
  restart: "no"                       # a killed broker must STAY dead until the harness restarts it
  cpus: "${BROKER_CPUS:-1.5}"
  mem_limit: "${BROKER_MEM:-2g}"
  ulimits: { nofile: { soft: 65536, hard: 65536 } }
  environment:
    RABBITMQ_ERLANG_COOKIE: rmqeval-cookie
    RABBITMQ_DEFAULT_USER: bench
    RABBITMQ_DEFAULT_PASS: bench
  healthcheck:
    test: ["CMD", "rabbitmq-diagnostics", "-q", "check_running"]
    interval: 5s
    timeout: 10s
    retries: 24
    start_period: 20s
services:
  rabbit1:
    <<: *rabbit
    container_name: rabbit1
    hostname: rabbit1
    ports: ["127.0.0.1:15672:15672"]   # management UI for the human; AMQP is NOT published
    volumes:
      - rabbit1_data:/var/lib/rabbitmq
      - ./docker/rabbitmq/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro
      - ./docker/rabbitmq/90-bench-base.conf:/etc/rabbitmq/conf.d/90-bench-base.conf:ro
      - ./docker/rabbitmq/91-bench-cluster.conf:/etc/rabbitmq/conf.d/91-bench-cluster.conf:ro
  rabbit2:
    <<: *rabbit
    container_name: rabbit2
    hostname: rabbit2
    volumes:   # same four mounts as rabbit1, with rabbit2_data
      - rabbit2_data:/var/lib/rabbitmq
      - ./docker/rabbitmq/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro
      - ./docker/rabbitmq/90-bench-base.conf:/etc/rabbitmq/conf.d/90-bench-base.conf:ro
      - ./docker/rabbitmq/91-bench-cluster.conf:/etc/rabbitmq/conf.d/91-bench-cluster.conf:ro
  rabbit3:
    <<: *rabbit
    container_name: rabbit3
    hostname: rabbit3
    volumes:   # same four mounts as rabbit1, with rabbit3_data
      - rabbit3_data:/var/lib/rabbitmq
      - ./docker/rabbitmq/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro
      - ./docker/rabbitmq/90-bench-base.conf:/etc/rabbitmq/conf.d/90-bench-base.conf:ro
      - ./docker/rabbitmq/91-bench-cluster.conf:/etc/rabbitmq/conf.d/91-bench-cluster.conf:ro
volumes:
  rabbit1_data: { name: rmqeval_rabbit1_data }
  rabbit2_data: { name: rmqeval_rabbit2_data }
  rabbit3_data: { name: rmqeval_rabbit3_data }
```
(`<<:` merges mappings only, which is why each service lists its volumes in full.)

**`compose/toxiproxy.yaml`**: service `toxiproxy` (`image: ${TOXIPROXY_IMAGE}`, `container_name: toxiproxy`, `cpus: "0.5"`, `mem_limit: 256m`). **`compose/monitoring.yaml`**: services `prometheus` (image `${PROMETHEUS_IMAGE}`, mounts `./monitoring/prometheus.yml`, port `127.0.0.1:9090:9090`) and `grafana` (image `${GRAFANA_IMAGE}`, port `127.0.0.1:3000:3000`, env `GF_AUTH_ANONYMOUS_ENABLED=true`, `GF_AUTH_ANONYMOUS_ORG_ROLE=Admin`, `GF_AUTH_DISABLE_LOGIN_FORM=true`, mounts the two provisioning directories and `monitoring/grafana/dashboards:/var/lib/grafana/dashboards`).

**`monitoring/prometheus.yml`**

```yaml
global: { scrape_interval: 2s, evaluation_interval: 2s }
scrape_configs:
  - job_name: rabbitmq
    static_configs:
      - targets: ["rabbit1:15692", "rabbit2:15692", "rabbit3:15692"]
```

**Grafana provisioning:** datasource `Prometheus`, `uid: prom`, `url: http://prometheus:9090`, default; dashboard provider reading `/var/lib/grafana/dashboards`. `scripts/fetch_dashboards.sh` downloads (these URLs returned HTTP 200 on 21 Nov 2026):

```
https://raw.githubusercontent.com/rabbitmq/rabbitmq-server/v4.4.1/deps/rabbitmq_prometheus/docker/grafana/dashboards/RabbitMQ-Overview.json
https://raw.githubusercontent.com/rabbitmq/rabbitmq-server/v4.4.1/deps/rabbitmq_prometheus/docker/grafana/dashboards/Erlang-Distribution.json
https://raw.githubusercontent.com/rabbitmq/rabbitmq-server/v4.4.1/deps/rabbitmq_prometheus/docker/grafana/dashboards/RabbitMQ-Quorum-Queues-Raft.json
```

If a dashboard shows "datasource not found", replace its datasource placeholders with `{"type":"prometheus","uid":"prom"}`. Then write `monitoring/grafana/dashboards/rmqeval-demo.json` by hand: **six panels** (published/confirmed/delivered msg/s, queue messages ready, queue messages unacked, node memory, connections, quorum-queue leader changes if available). Do not guess metric names: run `curl -s http://rabbit1:15692/metrics | grep -E 'messages_(ready|unacked|published|confirmed|delivered)|connections'` from the bench container and use what exists. This dashboard is **demo-only**; no analysis depends on it.

### 3.4 Resource profile (decided once, then frozen)

All containers are CPU-limited with Docker `cpus` (caps, not pinning; `cpuset` is not used because Docker Desktop's VM core numbering is opaque). `make doctor` reads `docker info --format '{{.NCPU}} {{.MemTotal}}'` and `sysctl -n hw.ncpu hw.memsize`, then prints which row applies:

| Docker VM CPUs | `BROKER_CPUS` | `BENCH_CPUS` | `RATE_SCALE` | Notes |
|---|---|---|---|---|
| ≥ 8 (recommended; ≥ 10 GiB RAM) | 1.5 | 3 | 1.0 | 3×1.5 + 3 = 7.5 ≤ 8 |
| 6–7 | 1.0 | 2 | 0.6 | all `rate_total` values are multiplied by 0.6 |
| 4–5 | 0.75 | 1.5 | 0.35 | |
| < 4 | — | — | — | stop and tell the user: the cluster experiments are not meaningful |

**Freeze rule:** the preset chosen at Phase 0 is used for *all* results that go into the slides. If it changes, every run is repeated or the earlier runs are discarded. `RATE_SCALE`, CPU limits and memory limits are stored in every `meta.json`. Single-node runs use the same per-broker limits as cluster runs so that single vs 3-node comparisons differ only in topology.

Host hygiene (enforced by `scripts/doctor_host.sh` as warnings, printed at every batch start): AC power connected (`pmset -g batt`), no sleep during batches (the batch is launched under `caffeinate -dimsu`), Low Power Mode off, no other heavy apps.

### 3.5 Makefile (use `.RECIPEPREFIX := >` so recipes need no tab characters)

```make
.RECIPEPREFIX := >
SHELL := /bin/bash
include docker/versions.env
export
BASE    = docker compose --project-directory . -p rmqeval --env-file docker/versions.env --env-file .env
SINGLE  = $(BASE) -f compose/base.yaml -f compose/single.yaml
CLUSTER = $(BASE) -f compose/base.yaml -f compose/cluster.yaml
BENCH   = docker exec bench
EXP    ?=

init:           ; cp -n .env.example .env || true
doctor:         ; bash scripts/doctor_host.sh
verify-images:  ; bash -c 'for i in $(RABBITMQ_IMAGE) $(PERFTEST_IMAGE) $(TOXIPROXY_IMAGE) $(PROMETHEUS_IMAGE) $(GRAFANA_IMAGE) $(MARP_IMAGE) $(PYTHON_IMAGE); do docker pull $$i || exit 1; docker image inspect --format "$$i {{index .RepoDigests 0}}" $$i; done' | tee docs/evidence/images.txt
lock:           ; docker run --rm -v "$$PWD":/w -w /w $(PYTHON_IMAGE) sh -c "pip install -q uv==$(UV_VERSION) && uv lock"
build:          ; RMQ_TOPOLOGY=single $(SINGLE) build bench
up-single:      ; RMQ_TOPOLOGY=single  $(SINGLE)  up -d --build --remove-orphans --wait
up-cluster:     ; RMQ_TOPOLOGY=cluster3 $(CLUSTER) up -d --build --remove-orphans --wait
up-single-net:  ; RMQ_TOPOLOGY=single  $(SINGLE)  -f compose/toxiproxy.yaml up -d --build --remove-orphans --wait
up-demo:        ; RMQ_TOPOLOGY=cluster3 $(CLUSTER) -f compose/monitoring.yaml up -d --build --remove-orphans --wait
down:           ; RMQ_TOPOLOGY=cluster3 $(CLUSTER) -f compose/toxiproxy.yaml -f compose/monitoring.yaml down --remove-orphans
shell:          ; docker exec -it bench bash
test:           ; $(BENCH) pytest -q
smoke:          ; $(BENCH) rmqbench run experiments/smoke_single.yaml && $(BENCH) pytest -q -m integration tests/integration/test_smoke_single.py
smoke-cluster:  ; $(BENCH) rmqbench run experiments/smoke_cluster3.yaml && $(BENCH) pytest -q -m integration tests/integration/test_smoke_cluster.py
check-clock:    ; bash scripts/check_clock.sh
calibrate:      ; $(BENCH) rmqbench calibrate
run:            ; $(BENCH) rmqbench run $(EXP)
analyze:        ; $(BENCH) rmqbench analyze
figures:        ; $(BENCH) rmqbench figures
slides:         ; docker run --rm -v "$$PWD":/home/marp/app $(MARP_IMAGE) slides/deck.md -o slides/deck.pdf --allow-local-files
demo:           ; docker exec -it bench rmqbench demo experiments/demo_failover_cluster3.yaml
demo-replay:    ; docker exec -it bench rmqbench demo-replay results/demo/latest
all-experiments:; bash scripts/overnight.sh
archive-raw:    ; bash scripts/archive_raw.sh
reproduce-quick:; $(MAKE) init build up-single smoke up-cluster smoke-cluster analyze figures
reproduce:      ; $(MAKE) reproduce-quick calibrate all-experiments analyze figures slides
```
No target deletes `results/raw`. `scripts/overnight.sh` runs, under `caffeinate -dimsu` and logging to `results/logs/batch_<utc>.log`: `make up-single` → all `*_single.yaml` core experiments → `make up-single-net` → stretch E8 (if enabled) → `make up-cluster` → all `*_cluster3.yaml` core experiments → `make analyze figures`. Experiment order inside the script is core first, stretch last (§8, Phase 6). `scripts/check_clock.sh`: read `time.monotonic_ns()` and `/proc/uptime` first in `bench`, then in a second container started from `$(PYTHON_IMAGE)`; pass iff for both containers `|monotonic_ns/1e9 − uptime_s| < 2` and the second reading is greater than the first and within 60 s of it.

### 3.6 Verifying the environment (before any experiment code is written)

Run these in order; paste the output into `docs/evidence/phase-0.txt`. All must pass.

- [ ] `make doctor` prints the VM CPUs/RAM, the chosen preset and "OK"; `.env` matches the preset.
- [ ] `make verify-images` pulls all seven images; digests saved to `docs/evidence/images.txt`.
- [ ] `make lock && make build` succeeds; `docker exec bench python --version` prints `Python 3.15.2`; `docker exec bench python -c "import aio_pika, pandas, pyarrow, matplotlib, docker, typer, pydantic, httpx, rich; print(aio_pika.__version__)"` prints `10.2.3`.
- [ ] `make up-single`: `docker ps` shows `bench` and `rabbit1 (healthy)`.
- [ ] From the bench container: `curl -s -u bench:bench http://rabbit1:15672/api/overview` returns JSON with `"rabbitmq_version":"4.4.1"`; `docker exec rabbit1 rabbitmq-diagnostics erlang_version` prints an OTP 29 version.
- [ ] `docker exec rabbit1 rabbitmqctl list_feature_flags` shows `khepri_db` enabled (the default metadata store).
- [ ] `docker inspect --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.RestartPolicy.Name}}' rabbit1` prints `1500000000 2147483648 no` (for the 1.5-CPU preset; the restart policy must be `no`).
- [ ] `curl -s http://rabbit1:15692/metrics | head` returns Prometheus text.
- [ ] **Round trip:** a 15-line script publishes 1 message with confirms to a new classic queue and consumes it (aio-pika); delete the script afterwards or keep it as `scripts/roundtrip.py`.
- [ ] **Statistics interval:** declare a queue, publish 1,000 messages with no consumer, poll `/api/queues/%2F/<q>` once per second for 5 s while publishing 100 more per second: `messages_ready` changes at roughly 1-second granularity (confirms `collect_statistics_interval = 1000` took effect).
- [ ] `make check-clock` passes.
- [ ] **Fault primitives:** from the bench container, with the Docker SDK: `kill` rabbit1 (it must stay down — no auto-restart), `start` it, and `/api/overview` answers again within 60 s.
- [ ] **Volume wipe:** create a queue, stop rabbit1, run the throwaway-container wipe against `rmqeval_rabbit1_data`, start rabbit1: the queue is gone and user `bench` exists again.
- [ ] `make up-cluster`: `docker exec rabbit1 rabbitmqctl cluster_status` lists 3 running nodes; `/api/nodes` returns 3 entries with `"running": true`.
- [ ] **Quorum on the cluster:** declare a quorum queue (via a connection to `rabbit3`, `x-queue-leader-locator: client-local`, `x-quorum-initial-group-size: 3`); `/api/queues/%2F/<q>` shows `"type":"quorum"`, `leader` = `rabbit@rabbit3`, 3 `members`.
- [ ] **Cluster fault primitive:** kill `rabbit3`; within 15 s the leader changes (poll the API from rabbit1); start `rabbit3`; it rejoins (3 running nodes within 90 s).
- [ ] `make up-demo` then open `http://localhost:3000` (anonymous Admin) and `http://localhost:9090/targets`: the 3 RabbitMQ targets are `UP` (bring the cluster up first).
- [ ] The Marp image runs: `docker run --rm $(MARP_IMAGE) --version`.

---

## 4. Experiment specifications

### 4.1 YAML experiment-file schema (every field)

`spec.py` must reject unknown keys (`extra="forbid"`). `name` must equal the file stem. Defaults shown in comments.

```yaml
name: e2_latency_vs_load_single          # required; == file stem
description: "Latency vs offered load, 1 KB, confirms on"   # required
tool: harness                            # harness | perftest                        (default harness)
topology: single                         # single | cluster3                          (required)
core: true                               # true = core experiment, false = stretch    (required)
reps: 3                                  # repetitions per configuration              (required)
seed: 20261121                           # run-order shuffle + padding seed           (default 20261121)
cooldown_s: 10                           # idle seconds after each run                (default 10)
network: { toxiproxy: false }            # true: clients connect through Toxiproxy     (default false)

queue:
  type: classic                          # classic | quorum                           (required)
  count: 1                               # number of queues                           (default 1)
  home_node: rabbit1                     # node where the queue (classic) / leader (quorum) lives
                                         #   default: rabbit1 (single) | rabbit3 (cluster3)
  delivery_limit: 20                     # quorum only -> x-delivery-limit            (default 20)

workload:                                # ignored when tool=perftest except size/persistent/queue
  producers: 3                           # processes                                  (default 2)
  consumers: 3                           # processes                                  (default 2)
  rate_total: 1000                       # msg/s over all producers, x RATE_SCALE     (required)
  size_bytes: 1024                       # >= 64                                      (default 1024)
  pattern: steady                        # steady | burst | ramp                      (default steady)
  burst: { factor: 5, at_s: 30, duration_s: 10 }          # pattern=burst; at_s relative to window start
  ramp:  { from_rate: 500, to_rate: 12000, duration_s: 60 }   # pattern=ramp
  confirms: true                         # publisher confirms                         (default true)
  persistent: true                       # delivery_mode 2; must be true for quorum   (default true)
  max_inflight: 2000                     # per producer; ignored when confirms=false  (default 2000)
  confirm_timeout_s: 10                  # no confirm by then -> outcome UNKNOWN      (default 10)
  prefetch: 100                          #                                            (default 100)
  ack: manual                            # manual | auto                              (default manual)
  processing_ms: 0                       # per-message consumer service time          (default 0)
  heartbeat_s: 5                         #                                            (default 5)
  client_nodes:                          # preferred node first; the others are the failover order
    producers: [rabbit1]                 #   default single: [rabbit1]; cluster3: [rabbit1, rabbit2, rabbit3]
    consumers: [rabbit1]                 #   default single: [rabbit1]; cluster3: [rabbit2, rabbit3, rabbit1]
  allow_client_limited: false            # override of the calibration cap (§7.5)      (default false)

phases:
  warmup_s: 15                           # discarded from throughput/latency windows  (default 15)
  duration_s: 60                         # measured window; steady runs only          (default 60)
  pre_fault_s: 30                        # fault runs only: steady time before the fault
  post_fault_s: 90                       # fault runs only: time from the fault until producers stop
  drain_timeout_s: 60                    #                                            (default 60)

fault: null                              # or:
# fault:
#   name: leader-kill                    # used in labels
#   trigger: auto                        # auto | manual (demo: wait for ENTER; fires by itself after pre_fault_s + 60 s)
#   steps:
#     - { at_s: 0,  action: kill,  target: leader }       # at_s is relative to the fault instant
#     - { at_s: 30, action: start, target: leader }       # "leader" is resolved once, at the first step, and remembered

sustain:                                 # peak-sustainable thresholds (§5.2)
  min_consumed_ratio: 0.95
  max_depth_growth: 0.02
  max_p99_ms: 1000
  max_error_ratio: 0.001
  majority: 0.5                          # fraction of reps that must pass (strictly more than)

perftest:                                # required iff tool=perftest
  producers: 2                           # -x
  consumers: 2                           # -y
  confirm_pending: 500                   # -c
  prefetch: 200                          # -q
  ack: manual                            # manual | auto (-a)
  time_s: 75                             # -z ; steady window = seconds 15..75
  extra_args: []

grid: {}                                 # dotted path -> list of values, e.g.
                                         #   { "queue.type": [classic, quorum], "workload.rate_total": [500, 1000] }
                                         # reserved key `variant`: list of partial specs (each with a `name`)
                                         #   that are deep-merged over the base, e.g.
                                         #   { variant: [ {name: burst, workload: {pattern: burst}}, … ] }
exclude: []                              # partial dicts removed from the product,
                                         #   e.g. [ { "queue.type": quorum, "workload.persistent": false } ]
label: "{queue.type}-{workload.rate_total}"   # template over resolved values (dotted paths, `variant.name`, `fault.name`)
```

**Fault step fields:** `at_s` (float ≥ 0), `action` (one of the actions in §2.6), `target` (node name, `leader`, `home`, or `consumer:<idx>`), and per-action extras: `toxic: {proxy, name, type, stream, attributes}` for `toxic_add`/`toxic_remove`; `value` for `set_disk_free_limit`.

**Complete example — a core fault experiment (`experiments/e6_leader_kill_cluster3.yaml`):**

```yaml
name: e6_leader_kill_cluster3
description: "F3: kill the quorum-queue leader (or the node hosting a classic queue) in the 3-node cluster"
topology: cluster3
core: true
reps: 5
queue: { type: quorum, home_node: rabbit3 }
workload:
  producers: 2
  consumers: 2
  rate_total: 1000
  size_bytes: 1024
  confirms: true
  persistent: true
  prefetch: 100
  ack: manual
  client_nodes: { producers: [rabbit1, rabbit2, rabbit3], consumers: [rabbit2, rabbit1, rabbit3] }
phases: { warmup_s: 15, pre_fault_s: 30, post_fault_s: 90, drain_timeout_s: 90 }
fault:
  name: kill-home-node
  trigger: auto
  steps:
    - { at_s: 0,  action: kill,  target: home }
    - { at_s: 30, action: start, target: home }
grid: { "queue.type": [quorum, classic] }
label: "{queue.type}-{fault.name}"
```

**Complete example — a PerfTest experiment (`experiments/e1_peak_throughput_single.yaml`):**

```yaml
name: e1_peak_throughput_single
description: "E1: peak throughput by message size and queue type (PerfTest, single node)"
tool: perftest
topology: single
core: true
reps: 3
queue: { type: classic }
workload: { rate_total: 1, size_bytes: 1024, persistent: true }   # rate_total unused by PerfTest (unthrottled); size/persistent/queue come from the grid
perftest: { producers: 2, consumers: 2, confirm_pending: 500, prefetch: 200, ack: manual, time_s: 75 }
grid:
  "queue.type": [classic, quorum]
  "workload.persistent": [true, false]
  "workload.size_bytes": [128, 1024, 16384, 131072]
exclude: [ { "queue.type": quorum, "workload.persistent": false } ]
label: "{queue.type}-{workload.persistent}-{workload.size_bytes}"
```
(For `tool: perftest` the validator relaxes `rate_total`/`duration_s`; the PerfTest arguments come from `build_perftest_args`.)

### 4.2 Workloads W1–W6

| ID | Name | Definition (exact) | Experiment | Status |
|---|---|---|---|---|
| W1 | Steady constant rate | 3 producers / 3 consumers, 1 KB, confirms on, persistent, prefetch 100, manual ack; **total** offered rate stepped over `[500, 1000, 2000, 3000, 4000, 6000, 8000]` msg/s (× `RATE_SCALE`; top steps trimmed/extended by §7.5) | E2 | **core** |
| W2 | Message-size sweep | sizes `[128, 1024, 16384, 131072]` bytes, unthrottled, via PerfTest (2P/2C) | E1 | **core** |
| W3 | Burst | base 2000 msg/s total; ×5 (10,000 msg/s) for 10 s starting at 30 s into the 70-s measured window (`duration_s: 70`); 3P/3C, 1 KB | E3 | **core** |
| W4 | Sustained overload | 3 producers at 3000 msg/s total; **2 consumers with `prefetch: 50` and `processing_ms: 100`** (consumer callbacks run concurrently, so capacity = consumers × prefetch ÷ service time = 2 × 50 ÷ 0.1 = 1000 msg/s); 60-s window; at the drain `processing_ms` is forced to 0; `drain_timeout_s: 120` | E3 | **core** |
| W5 | Concurrency shape | 2000 msg/s total, 1 KB: `1P/1C`, `4P/4C`, `4P/1C` (fan-in) × queue type | E3 | **core** |
| W6 | Delivery settings | at one fixed rate (70 % of the lowest E2 peak sustainable rate of the two single-node series, rounded to the nearest 500; 3000 if E2 is not yet available): prefetch `{1, 10, 100, 1000}` (manual ack) × queue type; plus `{auto ack, prefetch 100}`, `{confirms off, manual, prefetch 100}` × queue type, plus `{classic, persistent: false, confirms on, manual, prefetch 100}` → 13 configurations | E4 | stretch |

Every W-spec's *peak* profile rate (burst/ramp peak included) must not exceed the calibration cap (§7.5); if it does, reduce the burst factor to 3 and record it in `docs/DEVIATIONS.md`.

### 4.3 Failure scenarios F1–F9

All fault runs: 2 producers / 2 consumers, `rate_total: 1000`, 1 KB, confirms on unless the grid varies it, persistent, prefetch 100, manual ack, `warmup_s: 15`, `pre_fault_s: 30`. The harness **records** behaviour; it never asserts what the broker "should" do.

| ID | Status | Topology / file | Fault steps (at_s relative to the fault instant) | Grid | `post_fault_s` / `drain_timeout_s` | What is recorded |
|---|---|---|---|---|---|---|
| F1 | **core** | single — `e5_broker_crash_single` | `0 kill rabbit1` (SIGKILL); `20 start rabbit1` (volume kept) | queue.type × persistent × confirms, excluding quorum+transient → classic: 4, quorum: 2 = **6 configs** | 60 / 60 | durability by configuration; outage; loss/unknown/duplicates; recovery moments |
| F2 | stretch | single — `e5b_graceful_restart_single` | `0 stop rabbit1` (SIGTERM, timeout 60); `20 start rabbit1` | queue.type ∈ {classic, quorum}, persistent, confirms on = 2 configs | 60 / 60 | clean vs crash contrast |
| F3 | **core** | cluster3 — `e6_leader_kill_cluster3` | `0 kill home` (= rabbit3: the quorum leader, or the node hosting the classic queue); `30 start home`; clients on rabbit1/rabbit2 | queue.type ∈ {quorum, classic} = 2 configs | 90 / 90 | failover gap; classic queue unavailable until restart vs quorum re-election |
| F4 | stretch | cluster3 — `e6b_follower_kill_cluster3` | `0 kill rabbit3`; `30 start rabbit3`; `home_node: rabbit2`; clients `producers: [rabbit1]`, `consumers: [rabbit1]` | quorum = 1 config | 90 / 90 | should be nearly invisible (control) |
| F5 | **core** | cluster3 — `e6_quorum_loss_cluster3` | `0 kill rabbit2`; `0 kill rabbit3`; `30 start rabbit2`; `60 start rabbit3`; `home_node: rabbit1`; clients on rabbit1 only | quorum = 1 config | 120 / 120 | unavailability and resumption when the majority returns |
| F6 | **core** | single — `e7_consumer_crash_single` | `0 kill_consumer consumer:0`; `10 start_consumer consumer:0` (2 consumers share one queue) | queue.type ∈ {classic, quorum} = 2 configs | 60 / 60 | redelivery count; duplicates (bounded by `prefetch`); no loss expected |
| F7 | **core** (run as part of E3) | single — `e3_disk_alarm_single` | `0 set_disk_free_limit rabbit1 value=109951162777600` (a value larger than any free disk → disk alarm → publishers blocked); `20 set_disk_free_limit rabbit1 value="50MB"` (clears it) | queue.type ∈ {classic, quorum} = 2 configs | 60 / 60 | confirm stall (outage), backpressure, recovery; `disk_free_alarm` from the sampler |
| F8 | stretch | single — `e8_network_faults_single` (`network.toxiproxy: true`, `queue.type: quorum`) | variants: `latency` (`toxic_add` latency 50 ms on both streams at 0, `toxic_remove` at 20); `bandwidth` (bandwidth 1024 KB/s, 20 s); `reset` (`reset_peer` timeout 0 at 0, removed at 5) | 3 variants | 60 / 60 | latency inflation, throughput cap, reconnect behaviour |
| F9 | stretch | cluster3 — `e8_partition_cluster3` | variants: `partition` (`network_disconnect rabbit3` at 0, `network_connect rabbit3` at 30); `hang` (`pause rabbit3` at 0, `unpause rabbit3` at 30); `home_node: rabbit3`, clients on rabbit1/rabbit2 | 2 variants | 90 / 90 | Raft-based behaviour of leader isolation / hang |

`start_consumer` (action): the orchestrator spawns a replacement consumer process (same `consumer_id`, `part = k+1`). Targets other than `leader`/`home` are literal container names.

### 4.4 Experiment catalogue (exact grids and run counts)

| ID | File(s) | Tool | Status | Grid (exact) | Reps | Configs × reps = runs |
|---|---|---|---|---|---|---|
| — | `smoke_single`, `smoke_cluster3` | harness | gate | see §7.2 | 1 | 2 + 1 |
| — | `calibrate_single` | harness | gate | see §7.5 | 3 | per §7.5 |
| E1 | `e1_peak_throughput_single` | PerfTest | **core** | queue.type × persistent × size `[128,1024,16384,131072]`, excl. quorum+transient → **12** | 3 | 12 × 3 = **36** |
| E1 | `e1_peak_throughput_cluster3` | PerfTest | **core** | quorum, persistent, 4 sizes → **4** | 3 | 4 × 3 = **12** |
| E2 | `e2_latency_vs_load_single` | harness | **core** | queue.type `[classic, quorum]` × rate `[500,1000,2000,3000,4000,6000,8000]` → **14** | 3 | 14 × 3 = **42** |
| E2 | `e2_latency_vs_load_cluster3` | harness | **core** | quorum × same 7 rates → **7** | 3 | 7 × 3 = **21** |
| E3 | `e3_burst_overload_single` | harness | **core** | variant `[burst, overload]` × queue.type → **4** | 5 | 4 × 5 = **20** |
| E3 | `e3_concurrency_single` | harness | **core** | variant `[1P1C, 4P4C, 4P1C]` × queue.type → **6** | 3 | 6 × 3 = **18** |
| E3 | `e3_disk_alarm_single` | harness | **core** (F7) | queue.type → **2** | 5 | 2 × 5 = **10** |
| E4 | `e4_client_settings_single` | harness | stretch | the 13 configurations of W6 | 3 | 13 × 3 = **39** |
| E5 | `e5_broker_crash_single` | harness | **core** (F1) | 6 configs | 5 | 6 × 5 = **30** |
| E5 | `e5b_graceful_restart_single` | harness | stretch (F2) | 2 configs | 5 | **10** |
| E6 | `e6_leader_kill_cluster3` | harness | **core** (F3) | 2 configs | 5 | **10** |
| E6 | `e6_quorum_loss_cluster3` | harness | **core** (F5) | 1 config | 5 | **5** |
| E6 | `e6b_follower_kill_cluster3` | harness | stretch (F4) | 1 config | 5 | **5** |
| E7 | `e7_consumer_crash_single` | harness | **core** (F6) | 2 configs | 5 | **10** |
| E8 | `e8_network_faults_single` | harness | stretch (F8) | 3 variants | 3 | **9** |
| E8 | `e8_partition_cluster3` | harness | stretch (F9) | 2 variants | 3 | **6** |
| — | `demo_failover_cluster3` | harness | demo | single config, `trigger: manual` | 1 | live |

E2 repetitions: **3 for every step** (it is a sweep). If time remains after the core batch, add 2 more repetitions (`--reps 5` on a resumable batch) **only** for the two rate steps adjacent to each series' observed knee.

### 4.5 Run protocol (applies to every run)

1. **Fresh state:** `BrokerEnvironment.reset()` before *every* run (stop → wipe volumes → start → re-form cluster → declare topology). No state carries between runs.
2. **Warm-up:** `warmup_s = 15`; everything sent in the first 15 s is part of the run (and of the reliability accounting) but is **excluded from throughput and latency windows**.
3. **Measured window (steady runs):** `[t_start + 15 s, t_start + 15 s + 60 s)`. Throughput uses consumer first-delivery times in the window; latency uses messages whose `t_send` is in the window.
4. **Fault runs:** window definitions are in §5.4; the producers stop at `t_fault + post_fault_s`.
5. **Repetitions and order:** randomized complete block: for each repetition *r* the configurations of that spec are shuffled with `random.Random(seed + r)`; the resulting order is written to `results/raw/<exp>/plan.json` before the first run starts.
6. **Cooldown:** `cooldown_s = 10` of idle time after every run.
7. **Resumability:** a run is complete iff `run_complete.json` exists. Re-invoking `rmqbench run` skips complete runs and runs the rest in plan order. Failed runs are kept; they are re-run only with `--retry-failed` (the failed directory is first renamed `*.failed-<n>`).
8. **Draining:** §2.6 step 8 and §5.3.
9. **Batch order:** all single-topology specs, then all cluster3 specs; core before stretch; within a spec, the randomized plan.

### 4.6 `meta.json` — full contents

Every run writes this file at the end (a partial version is written at the start so a crashed run still has context). All keys are required unless marked optional.

```json
{
  "schema_version": 1,
  "run_id": "e2_latency_vs_load_single__a1b2c3d4__r02",
  "experiment": "e2_latency_vs_load_single", "config_id": "a1b2c3d4", "label": "quorum-4000",
  "rep": 2, "order_in_plan": 17, "plan_seed": 20261121,
  "spec_path": "experiments/e2_latency_vs_load_single.yaml", "spec_sha256": "…",
  "config": { "…the fully resolved RunConfig, every field…": null },
  "status": "ok",                       // ok | failed | env_mismatch
  "flags": ["client_limited"],          // §5.5 (may be empty)
  "drain_status": "complete",           // complete | timeout | n/a
  "timing": {
    "wall_start_utc": "2026-12-01T22:14:03Z",      // for humans only
    "t_start_ns": 0, "t_fault_ns": null,
    "marks_ns": { "warmup_end": 0, "producers_stop": 0, "drain_start": 0, "drain_done": 0, "run_end": 0 },
    "reset_s": { "stop": 0.0, "wipe": 0.0, "start": 0.0, "cluster": 0.0 }
  },
  "software": {
    "git_commit": "…", "git_dirty": false, "rmqbench_version": "1.0.0",
    "python": "3.15.2", "libs": { "aio-pika": "10.2.3", "pandas": "3.1.1", "…": "…" },
    "docker_server_version": "…", "docker_compose_version": "…",
    "rabbitmq_version": "4.4.1", "erlang_version": "…", "perftest_version": "2.26.0"   // perftest_version optional
  },
  "images": { "rabbitmq": { "tag": "rabbitmq:4.4.1-management", "digest": "sha256:…" },
              "bench": { "tag": "rmqeval-bench:local", "digest": "sha256:…" },
              "perftest": { "tag": "pivotalrabbitmq/perf-test:2.26.0", "digest": "sha256:…" } },   // perftest optional
  "host": { "model": "MacBook…", "chip": "Apple M…", "ncpu": 0, "mem_bytes": 0, "macos": "…",
            "on_ac_power": true,
            "docker_vm": { "ncpu": 0, "mem_bytes": 0, "kernel": "…" } },
  "resources": { "preset": "8cpu", "broker_cpus": 1.5, "broker_mem": "2g",
                 "bench_cpus": 3, "bench_mem": "3g", "rate_scale": 1.0 },
  "broker": { "topology": "single", "nodes": ["rabbit1"], "plugins": ["rabbitmq_management", "rabbitmq_prometheus"],
              "feature_flags": { "khepri_db": "enabled" },
              "conf_sha256": { "90-bench-base.conf": "…", "91-bench-cluster.conf": "…" },
              "queue_args": { "x-queue-type": "quorum", "x-delivery-limit": 20 },
              "queue_info": { "bench.q.0": { "type": "quorum", "leader": "rabbit@rabbit1", "members": ["rabbit@rabbit1"] } } },
  "clock": { "source": "time.monotonic_ns", "uptime_s_at_start": 0.0 },
  "calibration": { "max_clean_rate_per_producer": 0, "file_sha256": "…" },
  "workers": { "producers": 3, "consumers": 3,
               "counters": { "producer-0": { "sent": 0, "acked": 0, "nacked": 0, "unknown": 0, "returned": 0, "skipped_slots": 0 },
                             "consumer-0": { "delivered": 0, "unexpected": 0, "ack_failed": 0 } } }
}
```
(Comments in the JSON above are explanatory only; the real file is valid JSON.)

### 4.7 Time budget

Estimated minutes per run (reset + run + drain + cooldown): single steady ≈ 2.0; single fault ≈ 3.4; cluster steady ≈ 2.7; cluster fault ≈ 4.8 (the cluster reset alone is ≈ 1 min).

| Block | Runs | ≈ Time |
|---|---|---|
| E1 single + cluster | 36 + 12 | 72 + 32 min |
| E2 single + cluster | 42 + 21 | 84 + 57 min |
| E3 burst/overload, concurrency, disk alarm | 20 + 18 + 10 | 60 + 36 + 32 min |
| E5 (F1) | 30 | 102 min |
| E6 (F3, F5) + E7 (F6) | 10 + 5 + 10 | 48 + 28 + 34 min |
| **Core total** | **214** | **≈ 9.8 h** |
| Stretch (E4, F2, F4, E8) | 39 + 10 + 5 + 15 | ≈ 3.1 h |
| Calibration | — | ≈ 0.5 h |

Plan two overnight batches (core single-node specs on night 1, cluster specs on night 2). Levers if behind schedule, in this order: reps 5 → 3 for E5/E6/E7; drop the `classic/transient/confirms-off` configuration of E5; reduce E2 to 5 rate steps.

---

## 5. Metric definitions (exact)

### 5.0 Conventions

- **Time base:** `t0 = t_start_ns` from `meta.json`. "Relative seconds" = `(t_ns − t0) / 1e9`. **Bins** are 1 s wide: bin `k` = `[k, k+1)` relative seconds.
- **First delivery:** for each message key `(producer_id, seq)`, the delivery row with the smallest `t_recv_ns`. All later rows for the same key are *repeat deliveries*.
- **Window `W` (steady runs):** `[warmup_s, warmup_s + duration_s)` relative seconds. For fault runs there is no `W`; use the windows of §5.5.
- **Nearest-rank percentile** of `N` sorted values, `p` in (0,100]: the value at 1-based index `ceil(p/100 × N)`. No interpolation. `p50, p95, p99, p99.9` are always computed this way. Requirements: p99 needs `N ≥ 100`; p99.9 needs `N ≥ 1000`; otherwise the value is `null` (and `n` is reported).
- All latencies are stored and reported in **milliseconds** (float); throughput in **msg/s**; payload throughput in **MB/s** = `msg/s × size_bytes / 1e6` (payload bytes only).

### 5.1 Throughput

Per-second series (`bin_rates`):

| Series | Definition |
|---|---|
| `offered[k]` | number of publish rows with `t_send` in bin `k` |
| `published[k]` | number of rows with outcome `ACKED` and `t_confirm` in bin `k` (confirms off: rows with outcome `UNCONFIRMED` counted by `t_send` bin) |
| `consumed[k]` | number of **first deliveries** with `t_recv` in bin `k` |
| `consumed_all[k]` | all delivery rows with `t_recv` in bin `k` (includes repeat deliveries) |

Run-level values (steady runs): `offered_mean = Σ offered[k∈W] / duration_s`, likewise `published_mean`, `consumed_mean`. **`consumed_mean` is the throughput of record.** (PerfTest runs: mean `recv_rate` over seconds ≥ 15 of its output.)

**Peak sustainable throughput.** A *run* at target rate `r` (= `rate_total` after `RATE_SCALE`) is **sustainable** iff **all** hold:

1. `consumed_mean ≥ min_consumed_ratio × r` (default 0.95);
2. `depth_end − depth_start ≤ max_depth_growth × r × duration_s` (default 0.02), where `depth = messages_ready + messages_unacked` summed over queues, `depth_start` = median of the sampler's depth samples in the first 3 s of `W`, `depth_end` = median in the last 3 s of `W`;
3. per-run `p99 ≤ max_p99_ms` (default 1000 ms);
4. `(nacked + unknown + returned) / sent ≤ max_error_ratio` (default 0.001), where `sent` counts the whole run;
5. the run has neither the `client_limited` nor the `bench_cpu_saturated` flag.

A *configuration* (one rate step of a series) is sustainable iff the fraction of its **valid** repetitions that are sustainable is **strictly greater than `majority`** (0.5). For a *series* (identical configuration except the rate), scan rates in ascending order: **`peak_sustainable` = the highest rate such that that rate and every lower rate are sustainable**; `first_failing_rate` = the next tested rate. If every tested rate is sustainable, `peak_sustainable` = the highest tested rate and `knee_found = false`; if the lowest fails, `peak_sustainable = null`.

### 5.2 Latency

For a run, over the window `W`:

| Metric | Rows used | Formula |
|---|---|---|
| **End-to-end latency** `lat_e2e` | first deliveries whose `t_send ∈ W` | `t_recv − t_send` |
| **Coordinated-omission-corrected latency** `lat_co` | same rows | `t_recv − t_intended` (always ≥ `lat_e2e`) |
| **Confirm latency** `lat_confirm` | rows with outcome `ACKED` and `t_send ∈ W` | `t_confirm − t_send` |

Reported per run: `p50, p95, p99, p999, max` of `lat_e2e`; `co_p99` of `lat_co`; `confirm_p50, confirm_p99`; and `n`. **Aggregation across repetitions of a configuration:** median, min and max of the *per-run* values over valid reps. **Never** average percentiles. **CDF figures** use the *pooled raw samples* of all valid reps of the configuration: take the values at percentiles `[0,1,2,5,10,20,30,40,50,60,70,80,90,95,98,99,99.5,99.9,99.95,99.99,100]` (only those the sample size supports) and label the figure "pooled".

### 5.3 Reliability buckets (whole run, judged after the drain)

Join publish rows and delivery rows on `(producer_id, seq)`. Let `count(m)` = number of delivery rows for message `m`. The accounting covers **every** message of the run (warm-up included).

| Bucket | Exact rule |
|---|---|
| `sent` | number of publish rows |
| `acked`, `nacked`, `unknown`, `unconfirmed`, `returned` | number of rows with outcome `1, 2, 3, 4, 5` |
| `delivered_distinct` | number of messages with `count ≥ 1` |
| **`lost`** | `acked ∧ count = 0` — **only** if `drain_status = complete` and confirms were on; otherwise `null` |
| `lost_unconfirmed_mode` | confirms-off runs only: `unconfirmed ∧ count = 0` (then `lost = null`; charts label it "undelivered (no confirms)") |
| `unknown_delivered` / `unknown_undelivered` | `unknown ∧ count ≥ 1` / `unknown ∧ count = 0`. **`unknown` is never counted as lost.** |
| `nack_but_delivered` | `nacked ∧ count ≥ 1` (anomaly; reported, should be 0) |
| `nacked_undelivered` | `nacked ∧ count = 0` (expected) |
| `duplicates` | `Σ max(0, count − 1)` (extra deliveries) |
| `dup_messages` | number of messages with `count ≥ 2` |
| `redelivered_rows` | number of delivery rows with the broker's `redelivered` flag |
| `unexpected` | delivery rows whose key is not in the publish log **plus** consumer-counted bad-magic/`run_tag` messages; any value > 0 makes the run **invalid** |
| `out_of_order` | only when every queue has exactly one consumer and no consumer crash occurred; otherwise `null`. Take first deliveries without the `redelivered` flag, sort per producer by `t_recv`; count the rows whose `seq` is **smaller than the largest `seq` already seen** for that producer |
| `delivery_ratio` | confirms on: `(acked − lost) / acked`; confirms off: `delivered_distinct / sent`. `null` when `lost` is `null` and confirms are on |

If `drain_status = timeout` the run gets the flag `drain_incomplete`, `lost` and `delivery_ratio` are `null`, and the run is excluded from reliability aggregation (never silently counted as "lost").

### 5.4 Drain (exact)

After the producers stop, the orchestrator polls `queue_info` every 1 s. The drain is **complete** when `messages_ready + messages_unacked == 0` for **3 consecutive polls** *and* no delivery row has `t_recv` within the last 3 s. If `drain_timeout_s` elapses first: `drain_status = timeout`. (A killed node's queue may be unreachable; unreachable polls do not count toward the 3.)

### 5.5 Recovery metrics (fault runs only)

Notation: `t_f` = fault instant (`t_before_ns` of the first fault step); `P` = pre-fault window `[t_f − 20 s, t_f)`; `B` = median of `consumed[k]` over the bins fully inside `P`; `t_stop` = producers-stop instant; `t_drain` = drain-done instant.

**Gap thresholds.** `G = max(0.5 s, 20 × median inter-confirm gap in P)`, where inter-confirm gaps are the differences of consecutive sorted `t_confirm` of `ACKED` rows (all producers merged). `G_c` = the same for first-delivery times.

**R1 — client-visible outage.**
- `first_failure` = the earliest of: the first `connection_lost` event with `t ≥ t_f`; the smallest `t_send ≥ t_f` among rows with outcome `NACKED`, `UNKNOWN` or `RETURNED`. `null` if none.
- `gap` = among consecutive pairs `(c_i, c_{i+1})` of the sorted `t_confirm` list **plus the sentinel `t_stop`**, with `c_{i+1} > t_f` and `c_{i+1} − c_i > G`, the pair with the **largest** length (`null` if none). `gap_start = c_i`. If the pair's end is the sentinel, the producers never got confirms again: `never_resumed = true`.
- `outage_start = min(first_failure, gap_start)` over the non-null values. If both are null: `fault_invisible = true`, `outage_s = 0`, and R1 ends here.
- `outage_end = min { t_confirm : outcome = ACKED ∧ t_send ≥ outage_start ∧ t_confirm > outage_start }`. If no such row: `never_resumed = true`, `outage_s = null`, and `outage_censored_s = t_stop − outage_start`.
- `outage_s = outage_end − outage_start`. Also reported relative to the fault: `t_publish_resumed_s = outage_end − t_f`.

**R2 — consume resume.** Over the sorted first-delivery times `D` plus the sentinel `t_drain`: take the pair with the largest length that has `d_{i+1} > t_f` and `d_{i+1} − d_i > G_c`. `consume_stall_s` = its length (0 if none); `t_consume_resumed_s = d_{i+1} − t_f` (`null` if no stall). If its end is the sentinel: `consume_never_resumed = true`.

**R3 — throughput recovery.** Let `d` be the first bin `≥ floor(t_f_rel)` with `consumed[d] < 0.9 × B` and `d < t_stop_rel`. If none: `no_dip = true`, `t_recovered_s = 0`. Otherwise `t_recovered_s = k − t_f_rel` where `k` is the first bin `> d` such that bins `k … k+4` all have `consumed ≥ 0.9 × B` **and** lie fully inside `[t_f_rel, t_stop_rel)`. If no such `k`: `never_recovered = true`, `t_recovered_s = null`.

**R4 — backlog drained.** Depth series = sampler `messages_ready + messages_unacked` summed over queues (only rows with `ok = true`). `P_depth` = median depth in `P`. `threshold = P_depth + max(10, 0.02 × B)`. If depth never exceeds `threshold` after `t_f`: `no_backlog = true`, `t_drained_s = 0`. Otherwise `t_drained_s` = (time of the first of 3 consecutive samples after the depth peak with depth ≤ `threshold`) − `t_f`; `null` if never.

The recovery record also copies `lost`, `unknown`, `duplicates`, `delivery_ratio` from §5.3 so one table answers "what happened in this fault".

**Context metric `client_reconnect_s`:** the first `connection_restored` event with `t ≥ t_f`, minus `t_f` (`null` if no connection was lost). It separates client reconnect time from broker recovery and is reported next to R1.

### 5.6 Flags and run validity

| Flag | Rule |
|---|---|
| `client_limited` | within the measured window (steady) or the whole production period (fault runs), **any** worker has: mean `cpu_pct ≥ 85`; **or** the 95th percentile (across seconds) of `loop_lag_ms_p99 ≥ 20`; **or** more than 10 % of bins have `pacer_lag_ms_max ≥ 50` while at least half of those bins have `inflight < 0.9 × max_inflight` (a full in-flight window means *broker-limited*, not client-limited) |
| `bench_cpu_saturated` | the `bench` container's `cpu_pct ≥ 0.9 × BENCH_CPUS × 100` in more than 20 % of the window's bins |
| `drain_incomplete` | `drain_status = timeout` |
| `cpu_oversubscribed` | `producers + consumers + 1 > BENCH_CPUS` (from spec validation) |
| `unexpected_messages` | `unexpected > 0` |
| `returned_messages` | `returned > 0` |
| `env_mismatch` | topology verification in §2.4 failed |
| `sampler_gaps` | more than 5 consecutive seconds without an `ok` queue sample outside the interval `[t_f, t_f + post_fault_s]` |
| `redelivery_limit_risk` | quorum queue and `max(count) ≥ 15` for some message (the default delivery limit is 20); reported, not excluded |

**Validity:** a run is **invalid** (excluded from all aggregates, listed in `analysis_manifest.json` with its reason) if `status ≠ ok` or it has `unexpected_messages`, `returned_messages` or `env_mismatch`. Runs with `client_limited` / `bench_cpu_saturated` are *valid* but their points are drawn hollow and excluded from `peak_sustainable`. `drain_incomplete` runs are excluded from reliability aggregates only. Invalid runs are **diagnosed** (§7.7), never silently dropped or re-run.

---

## 6. Data pipeline, charts, slides and demo

### 6.1 Raw data layout and schemas

```
results/raw/<experiment>/plan.json
results/raw/<experiment>/<config_id>/rep<k>/
    meta.json                       # §4.6
    run_complete.json               # {"status": "ok|failed|env_mismatch", "flags": [...]}  — written LAST
    events-orchestrator.jsonl  events-producer<i>.jsonl  events-consumer<i>.jsonl
    producer-<i>.parquet
    consumer-<i>.part<k>.parquet
    worker_stats-producer<i>.csv  worker_stats-consumer<i>.csv
    queue_samples.csv  node_samples.csv  container_stats.csv
    broker-<node>.log               # last 2000 lines of `docker logs` of every broker container
    perftest_stdout.txt  perftest_timeseries.csv      # PerfTest runs only
```
`results/raw/` is **not** committed to git (size); `make archive-raw` creates `results_raw_<utc>.tar.gz` plus a `SHA256SUMS` file outside the repository (e.g. `~/rmqeval-archive/`). `results/processed/`, `results/figures/` and `results/raw_manifest.json` (list of run directories with their `meta.json` SHA-256) **are** committed.

**`producer-<i>.parquet`** (zstd): `producer_id uint16`, `seq uint64`, `t_intended_ns int64`, `t_send_ns int64`, `t_confirm_ns int64` (0 = none), `outcome uint8` (`1 ACKED, 2 NACKED, 3 UNKNOWN, 4 UNCONFIRMED, 5 RETURNED`).

**`consumer-<i>.part<k>.parquet`** (zstd): `consumer_id uint16`, `producer_id uint16`, `seq uint64`, `t_send_ns int64`, `t_recv_ns int64`, `redelivered bool`.

**`events-*.jsonl`**: one JSON object per line `{"t_ns": int, "src": str, "event": str, "data": {...}}`; event names are the closed list in §2.6.

**`worker_stats-*.csv`** (1 Hz): `t_ns, cpu_pct, inflight, sent, acked, nacked, unknown, blocked_ms, pacer_lag_ms_max, loop_lag_ms_p99, skipped_slots, delivered, ack_failed, link_state` (producer rows leave `delivered`/`ack_failed` empty, consumer rows leave the publish counters empty).

**`queue_samples.csv`** (1 Hz): `t_ns, ok, via_node, queue, leader_or_node, messages_ready, messages_unacked, consumers`. The sampler asks every node that is running and keeps the first successful answer; `ok=false` rows carry empty numbers.

**`node_samples.csv`** (1 Hz per node): `t_ns, node, ok, running, mem_used_bytes, mem_limit_bytes, mem_alarm, disk_free_alarm, fd_used, fd_total`.

**`container_stats.csv`** (1 Hz per container, brokers and `bench`): `t_ns, container, cpu_pct, mem_usage_bytes, mem_limit_bytes` where `cpu_pct = (Δcpu_total / Δsystem_cpu) × online_cpus × 100` and `mem_usage_bytes = usage − inactive_file`.

**`perftest_timeseries.csv`**: `t_s, send_rate, recv_rate, lat_min_us, lat_median_us, lat_p75_us, lat_p95_us, lat_p99_us` (columns that the pinned PerfTest version does not print are left empty — document which in `docs/DEVIATIONS.md`).

### 6.2 `rmqbench analyze` and the processed tables

`analyze` is idempotent, never modifies `results/raw/`, and executes: load each run → flags → throughput → latency → reliability → recovery (fault runs) → write tables → `analysis_manifest.json` (counts of runs per experiment, invalid runs with reasons, failed runs, drain-incomplete runs).

| Table | One row per | Columns |
|---|---|---|
| `runs.csv` | run | `run_id, experiment, config_id, label, rep, topology, tool, queue_type, persistent, confirms, ack, prefetch, size_bytes, producers, consumers, rate_total_target, pattern, fault_name, status, flags, valid, offered_mean, published_mean, consumed_mean, consumed_mb_s, sustainable, p50_ms, p95_ms, p99_ms, p999_ms, max_ms, co_p99_ms, confirm_p50_ms, confirm_p99_ms, sent, acked, nacked, unknown, unconfirmed, returned, delivered_distinct, lost, lost_unconfirmed_mode, unknown_delivered, unknown_undelivered, nack_but_delivered, duplicates, dup_messages, redelivered_rows, out_of_order, delivery_ratio, drain_status, outage_s, consume_stall_s, t_publish_resumed_s, t_consume_resumed_s, t_recovered_s, t_drained_s, client_reconnect_s, fault_invisible, never_resumed, no_dip, no_backlog, broker_cpu_pct_mean, broker_mem_peak_mib, bench_cpu_pct_mean` |
| `configs.csv` | configuration | the `runs.csv` identifiers plus `n_reps, n_valid`, and `median / min / max` of every numeric metric over valid reps; `sustainable_config` |
| `peak_sustainable.csv` | series | `experiment, series_label, peak_sustainable, first_failing_rate, knee_found` |
| `reliability.csv` | fault configuration | median/min/max over valid, drain-complete reps of `sent, acked, lost, unknown_delivered, unknown_undelivered, duplicates, dup_messages, delivery_ratio`, plus `n_reps` |
| `recovery.csv` | fault configuration | median/min/max of `outage_s, consume_stall_s, t_recovered_s, t_drained_s`, plus counts of `fault_invisible`, `never_resumed`, `never_recovered` |
| `perftest.csv` | E1 configuration | `queue_type, persistent, size_bytes, topology, recv_rate_median, recv_rate_min, recv_rate_max, mb_s_median, lat_median_us_median, n_reps` |
| `key_numbers.json` | — | every number that appears in text on a slide, each with `value`, `unit`, `source_table`, `filter` |

### 6.3 Style (all figures)

- Size 12 × 6.75 in (16:9), 200 dpi, saved as **PNG and SVG** by `plots.style.save`. Font size ≥ 14 pt, line width 2, markers size 7, grid alpha 0.25.
- **Palette (Okabe–Ito, colour-blind safe), identical in every figure:** classic single `#0072B2`; quorum single `#D55E00`; quorum cluster3 `#009E73`; published rate `#0072B2`; consumed rate `#E69F00`; queue depth `#999999`; outage band `#D55E00` (alpha 0.15); fault line black dashed; resume line `#009E73`; drained line `#CC79A7`. Transient messages use hatch `//`.
- **Error bars:** min–max over valid repetitions (never standard deviation; n is 3–5). **Hollow markers:** `client_limited`/`bench_cpu_saturated` points. A footnote lists `n` valid reps per point.
- **Every figure carries the caption:** "Relative comparison on a single laptop (Docker Desktop VM), RabbitMQ 4.4.1; not absolute performance." (`plots.style.caption`).
- Titles state the takeaway taken from the data (e.g. "Quorum queues sustain X× less load than classic at the same latency") — generated from `configs.csv` values, never typed by hand.

### 6.4 Figures (every chart, its experiment, axes and requirement)

| Figure file (`results/figures/`) | Experiment | Axes / encoding | Must show |
|---|---|---|---|
| `fig_e1_peak_throughput_by_size` | E1 (single) | Two panels. Left: x = message size (categorical 128 B…128 KB), y = `recv_rate` msg/s. Right: same x, y = MB/s. Grouped bars per (queue type, persistent); hatch for transient; error bars min–max | Throughput falls as size rises in msg/s but MB/s rises/saturates; classic vs quorum gap; persistent vs transient gap |
| `fig_e1_cluster_vs_single` | E1 | x = message size, bars: quorum single vs quorum cluster3 | Replication cost of a 3-node quorum queue |
| `fig_e2_latency_vs_load` | E2 | 1 row × 3 panels (classic-single, quorum-single, quorum-cluster3); x = offered rate msg/s; y = latency ms (log, shared); lines p50 solid, p95 dashed, p99 dotted (median of per-run values); error bars on p99; vertical grey line at `peak_sustainable`; hollow markers for client-limited points | The knee: where p99 diverges from p50 and sustainability fails |
| `fig_e2_throughput_vs_offered` | E2 | x = offered, y = consumed (msg/s); diagonal = ideal; one line per series | Saturation point and any shortfall |
| `fig_e2_latency_cdf` | E2 | x = latency ms (log), y = fraction ≤ x (log-complement scale for the tail); pooled samples at one load (the highest rate that is sustainable for **all** series), one line per series | Tail behaviour classic vs quorum vs cluster |
| `fig_e2_resources` | E2 | x = offered rate; left y = broker CPU % (median), right y = broker memory MiB; per series | What the broker is spending |
| `fig_e3_burst_timeseries` | E3 W3 | 3 stacked panels, shared x = seconds relative to the burst start; (a) published and consumed msg/s, (b) queue depth, (c) rolling 1-s p99 latency; one column per queue type; the representative rep (median of `t_drained`) bold, other reps faint | Backlog build-up, drain time, latency spike |
| `fig_e3_overload_timeseries` | E3 W4 | as above over the whole run | Queue growth rate ≈ offered − capacity; latency growth; drain after the producers stop |
| `fig_e3_concurrency` | E3 W5 | grouped bars: consumed msg/s (left) and p99 ms (right) per shape and queue type | Effect of fan-in / concurrency |
| `fig_e3_disk_alarm_timeline` | E3 F7 | fault-timeline style (below) | Publisher stall while the alarm is raised and resume after it is cleared |
| `fig_e4_settings_heatmap` (stretch) | E4 | heatmap rows = prefetch (1,10,100,1000), columns = queue type; cell = p99 ms; second heatmap = consumed msg/s; extra bar group for ack auto / confirms off / transient | Cost of delivery settings |
| `fig_fault_timeline_<experiment>_<label>` (one per fault configuration) | E5, E6, E7, F7 (+ stretch) | Two stacked panels, shared x = seconds relative to `t_f`. Top: `published` and `consumed` msg/s per second (representative rep bold, others faint). Bottom: queue depth. Vertical dashed black at 0 (fault); red band `[outage_start, outage_end]`; green solid at `t_consume_resumed`; orange dotted at `t_recovered`; purple dotted at `t_drained`; text box listing `lost / unknown / duplicates / delivery_ratio` of the representative rep | The signature chart: dip, outage window, recovery moments aligned with the data |
| `fig_recovery_boxplots` | E5–E7 | one panel each for `outage_s`, `t_recovered_s`, `t_drained_s`; x = fault configuration; box + individual points; censored points (`never_*`) drawn at the top with a marker | Variance and comparison of recovery across scenarios |
| `fig_reliability_table` | E5–E7 | rendered table (matplotlib) from `reliability.csv`; rows = fault configuration; columns = sent, acked, lost, unknown (delivered/undelivered), duplicates, delivery ratio; cells with `lost > 0` shaded red | Which configurations lose or duplicate messages |

`plots/registry.py` maps figure id → function; `rmqbench figures [--only ID]` regenerates and writes `results/figures/figures_index.csv` (figure file, source tables, generation time, git commit). The representative repetition is always the one whose key metric (`t_drained_s` for fault charts, `p99` for burst charts) is the **median** of the valid reps.

### 6.5 Slide deck (Marp)

`slides/deck.md` starts with:

```markdown
---
marp: true
theme: rmq
paginate: true
size: 16:9
---
```
`slides/theme.css` begins `/* @theme rmq */`; use a clean white background, 28-pt body, 40-pt titles, the palette of §6.3. Build: `make slides` (PDF). Every number in the deck's text comes from `results/processed/key_numbers.json` — the agent writes `slides/numbers.md` (generated, not hand-typed) and reads from it. **Exactly 12 slides:**

| # | Title | Content | Figures |
|---|---|---|---|
| 1 | Goal and scope | Four objectives (throughput, latency, delivery reliability, recovery); "Reproducing Results": experiment design that anyone can re-run; single laptop | — |
| 2 | Architecture and message flow | Compose network, bench container, 1- and 3-node brokers, message flow with confirms | `slides/assets/architecture.svg` (hand-written SVG of the diagram in §6.6) |
| 3 | Method and reproducibility | Protocol of §4.5 in 6 bullets; spec-driven; `meta.json`; `make reproduce`; validation (PerfTest cross-check result) | — |
| 4 | Peak throughput (E1) | Takeaways from `perftest.csv` | `fig_e1_peak_throughput_by_size`, `fig_e1_cluster_vs_single` |
| 5 | Latency vs load (E2) | Knee per series, tail | `fig_e2_latency_vs_load`, `fig_e2_latency_cdf` |
| 6 | Bursts and overload (E3) | Backlog, latency spike, drain; disk-alarm stall | `fig_e3_burst_timeseries`, `fig_e3_overload_timeseries` |
| 7 | Failure: broker crash (E5/F1) | What is lost under which configuration | `fig_fault_timeline_e5_*` (best 2) |
| 8 | Failure: cluster failover (E6/F3, F5) | Leader election vs classic queue unavailable; quorum loss | `fig_fault_timeline_e6_*` |
| 9 | Delivery reliability | Reliability table incl. consumer crash (F6) duplicates | `fig_reliability_table` |
| 10 | Recovery summary | Box plots | `fig_recovery_boxplots` |
| 11 | Threats to validity | Single laptop; Docker VM; correlated failures; client ceiling (harness_ceiling_ratio); fsync caveat; n = 3–5 | — |
| 12 | Conclusions → live demo | 4–5 conclusions each tied to a number; "now: the demo" | — |

Each slide has speaker notes (`<!-- ... -->`) listing the one sentence to say and the number it rests on.

### 6.6 Architecture diagram (for slide 2)

Draw `slides/assets/architecture.svg` (hand-written SVG, 1280×720, palette of §6.3) containing: the Docker VM frame; the `bench` box (orchestrator, producers, consumers, sampler, fault injector); the broker box (`rabbit1` alone, or `rabbit1–3` cluster with quorum replicas); arrows: AMQP publish → exchange `bench.x` → queue `bench.q.0` → consume; confirm arrow back to the producer; Docker socket arrow from the fault injector to the broker containers; optional Toxiproxy between clients and brokers; Prometheus/Grafana greyed "demo only".

### 6.7 Live demo — script, dashboard, fallback

**Demo spec** `experiments/demo_failover_cluster3.yaml`: quorum, `rate_total: 2000` (× `RATE_SCALE`), 2 producers / 2 consumers, 1 KB, confirms on; `warmup_s: 5`, `pre_fault_s: 20`, `post_fault_s: 40`; `fault.trigger: manual` (ENTER; auto-fires at `pre_fault_s + 60 s`); steps `0 kill home`, `25 start home`. Total about 75 s.

**Live dashboard** (`tools/demo.py`, `rich.live.Live`, refresh 4 Hz): header (run id, queue type, topology, phase and elapsed time); node table (3 rows: up/down from the latest `node_samples`, role `leader/follower` from `queue_info`); two sparklines (published vs consumed msg/s over the last 60 s); latency p50/p99 over the last 5 s; counters `sent / acked / nacked / unknown / delivered / duplicates`; an outage timer that starts at `connection_lost` or a confirm gap; at the end the summary block with `outage_s, t_consume_resumed_s, t_recovered_s, t_drained_s, lost, duplicates, unknown, delivery_ratio`. The dashboard reads the same per-second counters the workers write (`worker_stats`) — it must not add load to the brokers beyond the normal sampler.

**Script (≈ 6 minutes):**

1. *(T−30 min, before the class)* power connected; Docker Desktop running with the frozen preset; `make up-demo`; Grafana at `http://localhost:3000` loaded on the second screen/tab; run `make demo` once end-to-end; confirm `results/demo/latest` exists; close other applications.
2. *(0:00)* On slide 12 say: "Now the same experiment live." Switch to the terminal (large font) next to Grafana.
3. *(0:10)* `make demo`. Say what the sparklines are: published vs consumed per second; at ≈ 2000 msg/s both lines coincide.
4. *(0:40)* Press ENTER. The leader node's row turns red; the dashboard shows the outage timer; Grafana's confirm-rate panel dips. Say: "SIGKILL on the queue leader."
5. *(≈ 1:10)* Traffic resumes; the timer stops; the summary block prints. Read out three numbers: outage seconds, `lost` (confirmed but undelivered), `duplicates`.
6. *(≈ 2:00)* Switch to the matching figure `fig_fault_timeline_e6_quorum-*.png` from the 5-rep experiment: "Over 5 repetitions the outage was between A and B s (median M)" — numbers from `recovery.csv`.
7. *(≈ 3:00)* Show the classic-queue timeline from the same experiment: unavailable until the node restarts.
8. Take questions; the spec file `experiments/e6_leader_kill_cluster3.yaml` and `meta.json` are the "how to reproduce" answer.

**Fallback plan (decide within 10 seconds of a failure):**

| Tier | Trigger | Action |
|---|---|---|
| 1 | Docker/cluster fails to come up or the live run errors | `make demo-replay`: `rmqbench demo-replay results/demo/latest` re-renders the same dashboard from the saved events and samples at 1× speed (ENTER triggers the replayed kill at the recorded moment) |
| 2 | Replay or terminal fails | Play `slides/assets/demo_fallback.mp4` (screen recording of a successful live demo, made in Phase 7) |
| 3 | Video fails | Show the static figures `fig_fault_timeline_*` and the reliability table; narrate the same script |

In Phase 7 record **two** successful demo runs into `results/demo/<utc>/` and point `results/demo/latest` at the better one; keep both.

---

## 7. QA and testing rules for the coding agent

### 7.1 Unit tests on synthetic data (all must pass: `make test`)

Synthetic runs are built by helper functions in `tests/fixtures/synthetic_run_*.py` that return a `RunData` with hand-constructed DataFrames (no Docker needed). Each row below is a required test with its exact expectation.

| ID | Module | Input | Expected |
|---|---|---|---|
| L1 | `latency` | latencies 1…1000 ms (1000 values) | p50 = 500, p95 = 950, p99 = 990, p99.9 = 999, max = 1000 (nearest rank) |
| L2 | `latency` | 500 values | p99.9 = `null`; p99 = value at index 495 |
| L3 | `latency` | 50 values | p99 = `null` |
| L4 | `latency` | any run | `lat_co ≥ lat_e2e` for every row; `co_p99 ≥ p99` |
| A1 | `aggregate` | three reps with p99 = 10, 1000, 12 ms | config p99 = **12** (median), min 10, max 1000 — **not** 340.7 |
| A2 | `aggregate` | an invalid rep among 3 | `n_reps = 3`, `n_valid = 2`; aggregates use 2 |
| T1 | `throughput` | 100 first deliveries/s for 80 s, `warmup_s=15`, `duration_s=60` | `consumed_mean = 100.0`; repeat deliveries do not change `consumed_mean` but do change `consumed_all` |
| T2 | `throughput` | offered 1000, consumed 940 | run not sustainable (< 0.95) |
| T3 | `throughput` | offered 1000, consumed 960, depth flat, p99 100 ms, no errors | sustainable |
| T4 | `throughput` | as T3 but depth grows by 1500 over a 60-s window (allowed 1200) | not sustainable |
| T5 | `throughput` | as T3 but 0.2 % errors | not sustainable |
| T6 | `throughput` | per-rep sustainability `[T,T,F]` / `[T,T,F,F]` / `[T,F,F,F,F]` | config sustainable / **not** (0.5 is not > 0.5) / not |
| T7 | `throughput` | series rates `[500,1000,2000,4000]`, config-sustainable `[T,T,T,F]` | `peak = 2000`, `first_failing = 4000`, `knee_found = true` |
| T8 | `throughput` | `[T,F,T,F]` | `peak = 500` (scan stops at the first failure) |
| T9 | `throughput` | `[T,T,T,T]` / `[F,T,T,T]` | `peak = 4000, knee_found = false` / `peak = null` |
| R1 | `reliability` | 1 producer, seq 0–99 all `ACKED`; delivered: 0–89 once, 90–94 twice, 95–99 never; drain complete | `lost = 5`, `duplicates = 5`, `dup_messages = 5`, `delivered_distinct = 95`, `delivery_ratio = 0.95` |
| R2 | `reliability` | add seq 100–109 with outcome `UNKNOWN`, of which 3 delivered | `unknown_delivered = 3`, `unknown_undelivered = 7`, `lost` still 5 |
| R3 | `reliability` | 5 `NACKED` undelivered + 1 `NACKED` delivered | `nacked_undelivered = 5`, `nack_but_delivered = 1` |
| R4 | `reliability` | confirms off: 100 `UNCONFIRMED`, 97 delivered | `lost = null`, `lost_unconfirmed_mode = 3`, `delivery_ratio = 0.97` |
| R5 | `reliability` | single consumer, delivery order seq 0,1,3,2,4 | `out_of_order = 1`; with two consumers on the queue → `null` |
| R6 | `reliability` | R1 but `drain_status = timeout` | `lost = null`, `delivery_ratio = null`, flag `drain_incomplete` |
| R7 | `reliability` | delivery row with key not in the publish log | `unexpected = 1`, run invalid |
| C1 | `recovery` | consumed 100/s until `t_f = 45`; 0 during 45–52; 200/s during 52–57; 100/s afterwards; producers stop at 105; confirms: last before the stall at 45.0, first after at 51.5 (rows sent at 45.0–45.2 `UNKNOWN`); `connection_lost` at 45.2; depth 0 until 45, 700 at 52, falling 140/s to 0 at 57 | `outage_start = 45.0`, `outage_s = 6.5`, `t_publish_resumed_s = 6.5`, `consume_stall_s = 7`, `t_consume_resumed_s = 7`, `t_recovered_s = 7`, `t_drained_s = 12` |
| C2 | `recovery` | continuous confirms/deliveries across the fault, no failure events | `fault_invisible = true`, `outage_s = 0`, `no_dip = true`, `t_recovered_s = 0`, `no_backlog = true` |
| C3 | `recovery` | confirms stop at 45 until the end | `never_resumed = true`, `outage_s = null`, `outage_censored_s = t_stop − 45` |
| C4 | `recovery` | pre-fault gaps 1 ms (so `G = 0.5 s`); a 0.3-s gap after the fault, no failure events | `fault_invisible = true` |
| C5 | `recovery` | pre-fault median gap 50 ms (`G = 1.0 s`); a 0.8-s gap | ignored (`fault_invisible = true`) |
| C6 | `recovery` | consumed never recovers to 0.9·B before `t_stop` | `never_recovered = true`, `t_recovered_s = null` |
| FL1 | `flags` | one producer with mean `cpu_pct` 90 in the window | `client_limited` |
| FL2 | `flags` | `pacer_lag_ms_max ≥ 50` in 30 % of bins but `inflight` at the cap | **not** `client_limited` (broker-limited) |
| FL3 | `flags` | same but `inflight` far below the cap | `client_limited` |
| FL4 | `flags` | `unexpected = 2` | invalid |
| K1 | `codec` | encode/decode round trip with all fields at extreme values (`seq = 2**64−1`) | identical tuple; `HEADER.size == 36` |
| K2 | `codec` | bad magic, short body, version 2 | `ValueError` each |
| K3 | `codec` | `make_padding(63)` | `ValueError` (minimum size 64) |
| P1 | `pacing` | profile 1000 msg/s per producer | `due(t0 + 10 ms)` yields 10 intended times spaced exactly 1 000 000 ns |
| P2 | `pacing` | burst profile (base 100, ×5, `at_s=30`, `duration_s=10`, `warmup_s=15`) | `rate_at` = 100 before relative 45 s, 500 during [45, 55), 100 after |
| P3 | `pacing` | `skip_to(now)` after a 2-s outage at 1000 msg/s | returns 2000 and does not emit a catch-up burst |
| S1 | `spec` | unknown key anywhere | validation error |
| S2 | `spec` | quorum + `persistent: false`; fault + `duration_s`; no fault + no `duration_s`; `rabbit2` step on `single`; `size_bytes: 32` | one error each |
| S3 | `spec` | grid `{queue.type: [classic, quorum], workload.rate_total: [500, 1000]}` | 4 configs with distinct `config_id`s; identical specs give identical ids; `RATE_SCALE=0.5` halves `rate_total` |
| S4 | `spec` | `exclude: [{queue.type: quorum, workload.persistent: false}]` on the E1 grid | 12 configs |
| PL1 | `plan` | same seed twice | identical order; every block of `reps` contains each config exactly once; different seeds differ |
| PL2 | `plan` | a directory tree with `run_complete.json` for 3 items | `pending_items` excludes exactly those 3 |
| EV1 | `events` | any emitted name outside the closed list | `ValueError` |
| PT1 | `perftest` | `tests/fixtures/perftest_2.26.0_sample.txt` (a real capture) | parser returns the expected number of per-second rows and the final averages match the fixture's summary line |

### 7.2 Smoke test (a gate: nothing else runs until it passes)

`experiments/smoke_single.yaml`: single node, grid `queue.type ∈ {classic, quorum}`, 1 producer / 1 consumer, `rate_total: 500` (not scaled: `RATE_SCALE` is ignored for smoke), 1 KB, confirms on, persistent, manual ack, prefetch 100, `warmup_s: 3`, `duration_s: 10`, `drain_timeout_s: 30`, 1 rep. `tests/integration/test_smoke_single.py` must assert, for **each** run:

- [ ] `run_complete.json` status `ok`, `flags` empty, `valid = true`
- [ ] `sent` within 2 % of `500 × 13`; `acked == sent`; `nacked == unknown == returned == 0`
- [ ] `lost == 0`, `duplicates == 0`, `unexpected == 0`, `delivered_distinct == acked`, `delivery_ratio == 1.0`, `drain_status == "complete"`
- [ ] `consumed_mean` in `[490, 510]`
- [ ] `p99 < 250 ms` and every latency > 0
- [ ] all files of §6.1 exist and load; `queue_samples.csv` has ≥ 10 `ok` rows; `meta.json` contains every key of §4.6 and its `spec_sha256` matches the spec file
- [ ] after the run, the broker is reset by the *next* run: running the smoke spec twice in a row gives two valid runs (proves the reset works)

`experiments/smoke_cluster3.yaml`: quorum on the 3-node cluster, 2 producers / 2 consumers, 500 msg/s, `warmup_s: 3`, `pre_fault_s: 8`, `post_fault_s: 20`, steps `0 kill home`, `10 start home`, `drain_timeout_s: 60`, 1 rep. `test_smoke_cluster.py` asserts: status `ok`; `t_fault` event exists; `lost == 0`, `unexpected == 0`; the recovery record is computed without exceptions, `never_resumed == false`, and `t_recovered_s` is non-null or `no_dip` is true; `drain_status == "complete"`. If `lost > 0` here, **do not relax the assertion**: this is either a harness bug or a real finding — diagnose it (§7.7).

### 7.3 PerfTest cross-check (validates the harness's numbers)

Run after Phase 3, before any slide number is produced. Procedure (single node, fresh broker for each run, `docker/` limits identical to the harness runs):

| Case | PerfTest | Harness (same broker settings) |
|---|---|---|
| CC1 classic | 1 producer / 1 consumer, 1 KB, persistent, confirms (`-c 500`), prefetch 100 manual ack, `-r 2000`, 60 s, classic queue | 1P/1C, `rate_total: 2000`, same settings, `duration_s: 60`, 3 reps |
| CC2 quorum | same with `--quorum-queue` | same with `queue.type: quorum` |

**Pass criteria (blocking):** harness `consumed_mean` within **±5 %** of PerfTest's average receive rate (both ≈ 2000 msg/s), and harness `p50` within `max(1 ms, 30 %)` of PerfTest's median latency, in both CC1 and CC2. Save the comparison table to `docs/evidence/crosscheck.md`.

**Informational (not blocking):** *harness ceiling ratio* = (harness 1P/1C consumed rate at the calibrated `max_clean_rate_per_producer`) ÷ (PerfTest 1P/1C unthrottled `recv_rate` on the same queue). Report it on the threats-to-validity slide. If it is below 0.5, state on the E2 slide that latency measurements above the harness ceiling were not attempted and that E1 (PerfTest) supplies saturation throughput.

If a blocking criterion fails: do not proceed. Check, in order: clock probe, `t_send` stamping position, pacer lag/`client_limited` flags, ack mode / prefetch / confirm window differences between the two tools, PerfTest parser. Record the diagnosis in `docs/WORKLOG.md`.

### 7.4 Verification after each build phase

Every phase in §8 ends with: (1) `make test` green; (2) the phase's acceptance checklist executed, with command output saved to `docs/evidence/phase-N.txt`; (3) `git commit` and `git tag phase-N`; (4) a `docs/WORKLOG.md` entry. Do not start the next phase before this is done.

### 7.5 Client-bottleneck detection and calibration

**Goal:** never publish a number that measures Python instead of RabbitMQ.

1. **Per-process telemetry** (§2.6 `WorkerStats`): CPU %, event-loop lag, pacer lag, in-flight count, every second. The `client_limited` and `bench_cpu_saturated` flags (§5.6) are computed for every run and stored in `runs.csv`.
2. **`rmqbench calibrate`** (`experiments/calibrate_single.yaml`): single node, **classic queue, transient messages** (the cheapest broker path), 1 producer / 1 consumer, confirms on, 1 KB, per-producer rate steps `[1000, 2000, 3000, 4000, 6000, 8000, 10000, 12000]` msg/s (not scaled), `warmup_s: 10`, `duration_s: 20`, 3 reps. `max_clean_rate_per_producer` = the highest step at which **no** rep has `client_limited` or `bench_cpu_saturated`. Write `results/calibration.json`: `{"max_clean_rate_per_producer": N, "per_step": {...}, "bench_cpus": X, "git_commit": "...", "created_utc": "..."}`.
3. **Cap enforced at validation:** `cap_total = 0.7 × max_clean_rate_per_producer × workload.producers`. A spec whose *peak profile rate* (after `RATE_SCALE`) exceeds `cap_total` is rejected unless `allow_client_limited: true` (then every such run is flagged and plotted hollow).
4. **E2 trimming rule:** if the cap removes more than two of the seven E2 steps, first raise E2's `producers` and `consumers` from 3 to 4 (CPU permitting: `producers + consumers + 1 ≤ BENCH_CPUS + 2`), recompute the cap, then trim the remaining steps. Record every change in `docs/DEVIATIONS.md`. If no knee is found below the cap (`knee_found = false`), say so on the slide.
5. **Cross-tool check:** §7.3.
6. **Symptom check in analysis:** if two different queue types show the *same* plateau throughput within 3 % at the highest rates, treat it as client-limited until proven otherwise (check flags and PerfTest).

### 7.6 Traps to avoid (and how each is enforced)

| Trap | Why it matters | Enforcement |
|---|---|---|
| **Coordinated omission** | Closed-loop producers hide latency growth | Open-loop `Pacer`; `t_intended` stored; `lat_co` series; tests P1–P3, L4 |
| **Averaging p99 (or any percentile)** | Statistically meaningless | Per-run percentiles, median across reps; test A1; CDFs use pooled raw samples |
| **Quorum redelivery limit (default 20, `x-delivery-limit`)** | A message redelivered more than the limit is dead-lettered or dropped, which looks like loss | Declared explicitly (20) and recorded in `meta.broker.queue_args`; F6 crashes at most one consumer once; new flag `redelivery_limit_risk` when any message has `count ≥ 15` on a quorum queue — such a run is reported, not hidden |
| **Single-machine correlated failures** | Nodes share CPU, disk and kernel; no independent failures, no real network partitions; fsync semantics in a VM differ from real disks | Say so on the threats slide; never claim availability or durability numbers for real hardware; F9 labelled "isolation inside one Docker network" |
| **Reconnect policy polluting recovery time** | A 5-s library default would be added to every recovery | Own loop, 250 ms; `client_reconnect_s` reported next to the outage; test via event ordering in the smoke test |
| Wall-clock timestamps | NTP/sleep jumps corrupt latency | `monotonic_ns` only; `check-clock` |
| Warm-up included in windows | JIT/caches/queue creation skew results | 15-s warm-up excluded from throughput/latency windows |
| Carry-over state | Run N affects run N+1 | Wipe-and-recreate before every run |
| Judging loss before the drain | Backlog mislabelled as loss | §5.3/§5.4 rule; test R6 |
| Counting `unknown` as lost | Overstates loss (the broker may not have received it) | Separate buckets; test R2 |
| Retrying publishes inside the harness | Manufactures duplicates, hides broker behaviour | No retries (§2.4 step 6) |
| Silent re-runs "until green" | Cherry-picking | §7.7 rules; `--retry-failed` requires `--note` |
| Changing code mid-batch | Runs in one experiment would not be comparable | After the first full batch starts, `workload/`, `orchestrator.py`, `environment.py` change only for documented bug fixes; `meta.software.git_commit` is compared across runs of an experiment by `analyze` and any mixture is listed in `analysis_manifest.json` |
| Docker Desktop resource drift | Changing VM CPUs/RAM between runs | Stored in `meta.host.docker_vm`; `analyze` warns when it differs inside an experiment |
| Unreviewed generated numbers on slides | Typos / stale numbers | `key_numbers.json` is the only source; slides read it |
| Ignoring broker logs | Hidden crashes/alarms | The last 2000 log lines of each broker container are saved as `broker-<node>.log` in every run directory |

### 7.7 When a run fails or the numbers look wrong

**Rules**

1. **Diagnose before re-running.** Open `events-*.jsonl`, `broker-<node>.log`, `worker_stats-*.csv`, `node_samples.csv` of that run first. Write the finding (one paragraph) in `docs/WORKLOG.md`.
2. **Keep every failed or invalid run directory.** Failed runs are renamed `*.failed-<n>` only by `--retry-failed`, never deleted.
3. **`rmqbench run --retry-failed` requires `--note "<diagnosis>"`**; the note is appended to `results/raw/<exp>/retry_notes.jsonl` with the run id and timestamp.
4. **Never change thresholds, windows or definitions to turn a red run green.** A change to a definition requires a `docs/DEVIATIONS.md` entry and re-analysis of *all* runs.
5. **Surprising is not the same as wrong.** If a result contradicts expectations (e.g. quorum faster than classic in some case), first check it against PerfTest and the broker's documented behaviour; if it holds up, report it as a finding.
6. **Three strikes:** if the same failure occurs three times in a row, stop the batch, summarize the evidence for the user in `docs/WORKLOG.md`, and fix the cause before continuing.

**Playbook**

| Symptom | Check first | Likely cause → action |
|---|---|---|
| `lost > 0` with confirms on, no fault, either queue type | `producer-*.parquet` seq contiguity; `unexpected`; `drain_status`; broker log; `max(count)` | Harness bug (e.g. drain judged too early, producer exited before pending confirms resolved, consumer stopped early) → reproduce with the smoke spec at 500 msg/s, fix, re-run the affected experiments. If it reproduces at low rate with correct accounting it is a **finding**: keep, repeat 3 more reps, report |
| Latency values ≤ 0 or implausibly small | `make check-clock`; whether all clients run in the VM; `t_send` stamp position | Clock base mismatch or stamp after the publish call → stop; fix; invalidate runs |
| Same plateau for classic and quorum | flags; worker CPU in `worker_stats`; `calibration.json`; PerfTest at the same config | Client-limited → more processes (§7.5 step 4) or lower rates; keep PerfTest as the throughput reference |
| Run hangs in drain | `queue_samples` (ready/unacked), consumers alive (`worker_stats`), prefetch, `processing_ms` | Consumers stuck or `drain_event` not propagated → fix; if only a backlog, raise `drain_timeout_s` in the spec and document |
| Cluster does not re-form after reset | `docker logs rabbit2`; cookie; hostnames; start order; wipe really executed | Fix in `environment.py` (explicit waits on `/api/nodes`, never fixed sleeps without a check) |
| Dip in the chart does not line up with the fault line | `fault_step` events (`t_before_ns`, `t_after_ns`), Docker call latency, bin alignment | Time-base error → fix before any further fault run; if `docker kill` took > 2 s, record it |
| Broker restarted by itself | `docker inspect` restart policy; `docker events` | Policy must be `no` → fix compose |
| Many `unknown` outcomes in steady state | `confirm_timeout_s`, in-flight cap, broker CPU, `node_samples` alarms | Overload or alarm → lower the rate or document as saturation |
| Large spread between repetitions | run order, `container_stats` of `bench`, host load, thermal throttling (`pmset -g thermlog`), AC power | Environment noise → repeat the block later; report the spread honestly; never drop the high/low rep without a documented technical cause |
| `queue_samples` mostly `ok=false` | management API reachable, `collect_statistics_interval`, sampler timeout | Fix sampler (try other nodes); runs with `sampler_gaps` are flagged |
| Exception in `run_one` | `run_failed` event traceback | Fix the code, add a regression test, then `--retry-failed --note ...` |

---

## 8. Build order

Build in this order. A phase is **done** only when its acceptance criteria are met (§7.4). Dates assume work starts Saturday 21 November 2026; the data freeze is Friday 4 December 18:00; the presentation is Tuesday 8 December.

**If the agent cannot finish everything, cut in this order: (1) E8 / F9, (2) E4, (3) F2 / F4.** Everything else is core. When adding stretch items back (time permitting), add in the reverse order: F2/F4 first, then E4, then E8/F9.

### Phase 0 — Environment and scaffolding (Sat 21 – Sun 22 Nov)

Tasks: create the repository and the tree of §2.1 (empty modules with docstrings are fine); write `docker/versions.env`, `.env`, Dockerfile, `pyproject.toml`, compose files, broker config files, `Makefile`, `scripts/doctor_host.sh`, `scripts/check_clock.sh`; `make lock`; fetch Grafana dashboards; initialise `docs/*.md`.

**Done when:**
- [ ] every item of §3.6 passes and its output is in `docs/evidence/phase-0.txt`
- [ ] resource preset chosen by `make doctor`, `.env` written, preset recorded in `docs/WORKLOG.md` (it is now frozen)
- [ ] `make test` collects and runs (zero or placeholder tests) inside the bench container
- [ ] git tag `phase-0`

### Phase 1 — Harness core (Sun 22 – Mon 23 Nov)

Tasks: `workload/codec.py`, `pacing.py`, `link.py`, `logs.py`, `stats.py`, `control.py`, `producer.py`, `consumer.py`; unit tests K1–K3, P1–P3.

**Done when:**
- [ ] tests K1–K3, P1–P3 pass
- [ ] a throw-away driver (`scripts/dev_run.py`, not part of the final product) runs 1 producer + 1 consumer for 10 s at 500 msg/s with confirms against the single broker (classic and quorum) and produces Parquet files whose rows join: `sent == acked == delivered_distinct`, zero duplicates
- [ ] killing the broker mid-run (`docker kill rabbit1`) then starting it: producers emit `connection_lost` / `connection_restored`, resume without manual intervention, and the pacer reports `skipped_slots > 0`
- [ ] killing a consumer via its `crash_event`: the part file is flushed, a replacement part is created, and redeliveries appear with `redelivered = true`
- [ ] git tag `phase-1`

### Phase 2 — Orchestrator, collectors, run protocol (Mon 23 – Tue 24 Nov)

Tasks: `env.py`, `spec.py`, `plan.py`, `environment.py`, `collect/*`, `faults/*`, `orchestrator.py`, `runner.py`, `cli.py` (`doctor`, `validate-spec`, `plan`, `run`); smoke specs; tests S1–S4, PL1–PL2, EV1.

**Done when:**
- [ ] `make smoke` passes all assertions of §7.2 for classic and quorum, twice in a row
- [ ] `rmqbench plan experiments/smoke_single.yaml` prints a deterministic order; running the batch twice skips completed runs (resume)
- [ ] a deliberately broken spec (e.g. a nonexistent node) produces a kept directory with `status: failed`, a `run_failed` event with traceback, and the batch continues and reports it in red
- [ ] `--retry-failed` without `--note` is refused
- [ ] `make up-cluster && make smoke-cluster` passes (cluster reset, leader lookup, kill/start, recovery record computed)
- [ ] `meta.json` validated against the key list of §4.6
- [ ] git tag `phase-2`

### Phase 3 — Metrics, analysis, PerfTest, calibration (Wed 25 – Thu 26 Nov)

Tasks: `metrics/*` and tests L1–L4, A1–A2, T1–T9, R1–R7, C1–C6, FL1–FL4; `rmqbench analyze` writing the tables of §6.2; `perftest.py` + fixture + PT1; `plots/style.py` and the E2 chart prototype; calibration; cross-check.

**Done when:**
- [ ] all §7.1 tests pass
- [ ] `rmqbench analyze` on the smoke and calibration data produces `runs.csv`, `configs.csv`, `analysis_manifest.json` without errors
- [ ] `fig_e2_latency_vs_load` renders from calibration/smoke data with correct axes, palette and caption
- [ ] `results/calibration.json` exists; E2 grids adjusted per §7.5 (changes in `docs/DEVIATIONS.md`)
- [ ] PerfTest cross-check CC1/CC2 pass (`docs/evidence/crosscheck.md`)
- [ ] git tag `phase-3`

### Phase 4 — Workload experiments E1–E3 and their figures (Fri 27 – Sat 28 Nov)

Tasks: write all specs for E1 (single, cluster3), E2 (single, cluster3), E3 (burst/overload, concurrency, disk alarm); `rmqbench validate-spec` them; pilot each with `--reps 1` (single-node ones now; cluster3 ones after Phase 5 has verified the cluster); figures `fig_e1_*`, `fig_e2_*`, `fig_e3_*`.

**Done when:**
- [ ] all specs validate and `plan` shows the expected number of runs (§4.4)
- [ ] a 1-rep pilot of every single-node E1–E3 spec finished; every run is valid or its invalid flag is explained in `docs/WORKLOG.md`
- [ ] E3 pilot shows queue growth in W4 and a drain; the disk-alarm pilot shows a confirm stall and `disk_free_alarm = true` in `node_samples.csv`
- [ ] figures render from pilot data
- [ ] **Batch A starts Saturday night** (single-node E1, E2, E3 core specs, full repetitions): `scripts/overnight.sh` in `caffeinate -dimsu`, log in `results/logs/`
- [ ] git tag `phase-4`; from now on the code-freeze rule of §7.6 applies

### Phase 5 — Cluster and failure experiments (Sun 29 Nov – Tue 1 Dec)

Tasks: specs for F1, F3, F5, F6 (and F7 if not done in Phase 4); recovery metrics integrated; fault timeline, recovery box plot, reliability table figures; pilot every fault spec with `--reps 1`.

**Done when:**
- [ ] each fault pilot's timeline chart is inspected: the dip aligns with the fault line; recovery moments are plausible against the event log; no exceptions; `lost`/`unknown`/`duplicates` are consistent with the raw data (spot-check one message by hand in pandas)
- [ ] F5 pilot: producers stall (confirm gap) after both kills and resume after the first `start`; F6 pilot: `duplicates ≤ prefetch` and `lost == 0`
- [ ] E1/E2 cluster3 pilots are valid
- [ ] **Batch B (single-node faults: E5/F1, E7/F6, F7)** starts Mon 30 Nov night once the single-node fault pilots pass; **Batch C (cluster3: E1, E2, E6/F3+F5)** starts Tue 1 Dec night
- [ ] git tag `phase-5`

### Phase 5S — Stretch (only if Phase 5 is done by Tue 1 Dec and no batch is behind)

In the order F2/F4 → E4 → E8/F9: implement, pilot, add to the Thursday-night batch. Skipped items are listed under "Not done" in `docs/WORKLOG.md` and on the threats slide if relevant.

### Phase 6 — Full batches and data freeze (Tue 1 – Fri 4 Dec)

- Night of 28→29 Nov: Batch A. Night of 30 Nov→1 Dec: Batch B. Nights of 1→2 and 2→3 Dec: Batch C (resumable; rerun the same command to continue). Daytime: `rmqbench analyze`, inspect `analysis_manifest.json`, diagnose invalid/failed runs per §7.7, repair, re-run with `--retry-failed --note`. Night of 3→4 Dec: stretch and repairs.
- **Freeze Fri 4 Dec 18:00:** `make analyze figures`; `make archive-raw`; commit `results/processed`, `results/figures`, `results/raw_manifest.json`; tag `data-freeze`.

**Done when:**
- [ ] every core spec has all its runs complete, or each missing run is listed with its diagnosis
- [ ] `results/raw` contains no overwritten directories (failed runs are `*.failed-<n>`)
- [ ] `analysis_manifest.json` lists invalid runs with reasons and shows no mixture of `git_commit` values inside an experiment (or the mixture is explained)
- [ ] `key_numbers.json` generated; all §6.4 core figures regenerate with `make figures`
- [ ] raw archive and checksums created; tag `data-freeze`

### Phase 7 — Slides, demo, documentation (Sat 5 – Mon 7 Dec)

Tasks: `slides/deck.md` + `theme.css` + `architecture.svg` + `numbers.md`; `tools/demo.py` (live dashboard + replay); two recorded demo runs and the fallback video; `README.md`, `docs/THREATS_TO_VALIDITY.md`; fresh-clone reproduction test.

**Done when:**
- [ ] `make slides` builds a 12-slide PDF; every number in it is traceable in `key_numbers.json`; every figure has the caption of §6.3
- [ ] `make demo` succeeds twice in a row from a cold start (`make down && make up-demo`); `make demo-replay` works with Docker stopped except the bench container
- [ ] `slides/assets/demo_fallback.mp4` exists
- [ ] from a **fresh clone** on the same machine: `make init build up-single smoke up-cluster smoke-cluster analyze figures` (= `make reproduce-quick`) completes
- [ ] README explains: what it is, prerequisites (Docker Desktop, make, git), the preset, `make reproduce-quick`, `make reproduce`, directory map, how to read a run directory, the caveat of D6
- [ ] tag `phase-7`; the user receives a short summary: what was built, what was cut, what to rehearse

---

## 9. Ambiguities resolved

Anything that was vague, assumed or open in the proposal is decided here, with the reason.

| # | Question | Decision | Why |
|---|---|---|---|
| 1 | Which RabbitMQ version? | 4.4.1 (`rabbitmq:4.4.1-management`) | "Latest" at writing; 4.4.0 notes contain no change affecting this design |
| 2 | Which Python? | 3.15.2 | Latest stable; every pinned dependency has wheels for it on arm64 and amd64 |
| 3 | E2 repetitions: the proposal's text said 3 for sweeps and 5 for key experiments, its table said 5 for E2 | 3 per rate step, +2 only near the knee if time remains | E2 is a sweep; keeps the budget at ≈ 10 h |
| 4 | F7 had no experiment number; "low memory watermark" is not deterministic | F7 belongs to E3; triggered with a disk-free alarm via `set_disk_free_limit` | Deterministic regardless of the Erlang memory baseline; fits the backpressure family |
| 5 | What does "transient" mean? | `delivery_mode = 1` messages in a **durable** classic queue; quorum queues are always persistent | Transient queues are a deprecated feature; quorum cannot be non-durable |
| 6 | Reset granularity | Before **every** run | Independence; cost budgeted |
| 7 | Warm-up 10 or 15 s? | 15 s | The proposal said 10–15; the longer value is safer for quorum queues |
| 8 | Reconnect details | Plain `aio_pika.connect`, 250 ms retry, 2-s connect timeout, heartbeat 5 s | Verified: robust default is 5 s + 1 s channel pause |
| 9 | Producer behaviour during an outage | No sends, no seq assigned, schedule reset on reconnect, `skipped_slots` logged | Avoids a catch-up burst confounding recovery; keeps accounting clean |
| 10 | Client/leader placement in the cluster | Leader/home node `rabbit3`; producers connect to `rabbit1`, consumers to `rabbit2` (failover order given); F3 kills the home node; F4/F5/F9 override placement in the spec | F3 then measures queue failover, not "my own node died" |
| 11 | Reliability when confirms are off | `lost = null`; report `lost_unconfirmed_mode` | Without confirms "confirmed" has no meaning |
| 12 | Out-of-order metric with several consumers | `null` unless one consumer per queue and no crash | Competing consumers legitimately interleave |
| 13 | "Peak sustainable throughput" thresholds | §5.1 values (95 %, 2 % depth growth, p99 ≤ 1 s, 0.1 % errors, majority > 0.5) | Exact, testable definitions |
| 14 | Recovery moments when the fault is invisible or never resolves | `fault_invisible`, `never_resumed`, `never_recovered`, `no_dip`, `no_backlog` flags with censored values | Prevents undefined values in charts |
| 15 | Drain failure | `drain_incomplete`; reliability `null`; run excluded from reliability only | Never turns a backlog into "loss" |
| 16 | CPU limits and `cpuset` | `cpus` limits with presets; no `cpuset` | Docker Desktop VM core numbering is opaque |
| 17 | Process counts | E2: 3 producers + 3 consumers; calibration may raise to 4 | Each Python process is single-threaded; scale by processes |
| 18 | `rate_total` meaning | Total across producers; multiplied by `RATE_SCALE` | One knob adapts the plan to weaker laptops |
| 19 | Partition handling setting in the proposal | Removed (§10) | No effect in 4.3+ |
| 20 | Where PerfTest output comes from | Parser written against a captured real output (fixture first) | Console format changed in 2.20 |
| 21 | Raw data in git? | No; archive + checksums; processed tables and figures in git | Size; reproducibility via specs and the archive |
| 22 | Unroutable messages | `mandatory=True`, returns counted as `RETURNED`, run flagged invalid | A missing binding must not look like a lost message |
| 23 | Percentile method | Nearest rank with minimum-N rules | No interpolation ambiguity |
| 24 | Statistics across repetitions | median with min–max (no confidence intervals) | n = 3–5; honest and simple |
| 25 | W6 fixed rate | 70 % of the lowest E2 single-node peak sustainable rate, rounded to 500; 3000 until E2 exists | Sub-saturation so settings effects are visible |
| 26 | Grafana dashboards | Official JSON from the 4.4.1 tag + one custom demo dashboard | Verified URLs; custom fallback if datasource names mismatch |
| 27 | Marp execution | Docker image `marpteam/marp-cli:v4.5.1` | Host needs no Node |
| 28 | Schedule start | Sat 21 Nov (the proposal assumed Fri 20) | Today's date |
| 29 | Demo fault trigger | ENTER in the terminal; auto-fires after `pre_fault_s + 60 s` | Presenter control with a safety net |
| 30 | Consumer concurrency model | aio-pika runs callbacks concurrently; `processing_ms` models service time; capacity = consumers × prefetch ÷ service time | Needed to construct the overload workload W4 correctly |

---

## 10. Changes I recommend (not applied silently)

These are the places where I now think the proposal should differ from what was written. The plan above already uses the *recommended* value where noted; tell the user if they prefer the original.

1. **RabbitMQ 4.3.x → 4.4.1.** The proposal named the 4.3 series as current (that was the newest release in my search at the time). The 4.4 series exists now (`4.4.1`, OTP 29.1.2), and "latest" was requested. *Plan uses 4.4.1.* If the user prefers the more established line, use `rabbitmq:4.3.8-management`; no other change is needed.
2. **Drop `cluster_partition_handling = pause_minority`.** In 4.3+ Mnesia and the partition-handling strategies were removed; the key is accepted but ignored. Consequence for F9: behaviour is purely Raft-based (quorum queues and the Khepri metadata store); describe it that way on the slides. *Plan applies this.*
3. **Python 3.12 → 3.15.2.** The proposal said 3.12. *Plan uses 3.15.2* because the user asked for the latest and dependency wheels were verified. If any wheel problem appears in practice, fall back to 3.14 and record it in `DEVIATIONS.md`.
4. **F7 trigger: disk-free alarm instead of a low memory watermark**, and F7 assigned to E3. *Plan applies this* (see §9 #4).
5. **E2 repetitions 5 → 3** (sweep), +2 near the knee if time remains. *Plan applies this.*
6. **Add a calibration gate and a hard cap on offered rate** (`rmqbench calibrate`, §7.5). The proposal only said "check client CPU"; a cap makes the "measuring Python" risk enforceable. *Plan applies this.*
7. **Add the CO-corrected latency series and the `redelivery_limit_risk` / `client_reconnect_s` fields.** Small additions that make two of the proposal's traps measurable. *Plan applies this.*
8. **Consider cutting E5's `classic/transient/confirms-off` configuration** if the schedule slips: it is the cheapest cut inside a core experiment and does not change the story. *Not applied; a lever in §4.7.*
9. **Ask the professor (or the user should check) how long the live demo may last.** The demo is scripted for ≈ 6 minutes; if the slot is shorter, drop steps 6–7 of §6.7. *Not applied.*

---

## Appendix A — Master checklist (the agent ticks these at the end)

**Environment and design**
- [ ] Versions exactly as §3.1; digests recorded; resource preset frozen
- [ ] All D1–D24 decisions present in code (§1.1 non-negotiables re-checked)

**Harness and orchestrator**
- [ ] Message schema §2.3; topology §2.4; confirm flow; consumer ack flow (record-then-ack)
- [ ] Explicit reconnect loop; no `connect_robust`; no publish retries
- [ ] Open-loop pacer with `t_intended`; lag and `skipped_slots` logged
- [ ] Reset before every run; `meta.json` complete; events and samples written
- [ ] Fault actions of §2.6 implemented and logged; leader target cached per run

**Experiments**
- [ ] All specs of §4.4 exist, validate, and match their grids and run counts
- [ ] W1–W6 and F1–F9 implemented (core: W1–W5, F1, F3, F5, F6, F7; stretch: W6, F2, F4, F8, F9)
- [ ] Core batches complete; stretch only if time allowed; cuts listed

**Metrics and QA**
- [ ] §5 definitions implemented exactly; §7.1 tests all pass
- [ ] Smoke (single and cluster) pass; PerfTest cross-check passes; calibration done
- [ ] Failed/invalid runs kept and diagnosed; no silent re-runs; retry notes present

**Outputs**
- [ ] Processed tables and `key_numbers.json`; every §6.4 core figure with caption and palette
- [ ] 12-slide Marp deck builds; numbers traceable
- [ ] Demo works live, in replay, and from video; README and threats document complete
- [ ] Fresh-clone `make reproduce-quick` works

*End of plan.*
