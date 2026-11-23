# rabbitmq-eval — RabbitMQ performance and reliability under variable workloads and failures

A reproducible benchmark of RabbitMQ 4.4.1 on one laptop. It measures four things:

- **throughput**: messages per second, by queue type (classic, quorum), persistence and message size;
- **latency**: how end-to-end delay grows with offered load;
- **delivery reliability**: which messages are lost, unknown or duplicated when something fails;
- **recovery**: how long clients notice a failure and how long until throughput is back to normal.

It runs on a single node and on a 3-node cluster. Faults are injected on purpose: a broker crash, killing the queue's leader, losing 2 of 3 nodes, a consumer crash, and a full disk.

Every experiment is a YAML spec under `experiments/`. One command runs it. Every run writes its raw logs and a `meta.json` describing exactly what ran. The design is specified in [implementation-plan.md](implementation-plan.md), and every departure from it is listed in [docs/DEVIATIONS.md](docs/DEVIATIONS.md).

> **Read the numbers as relative comparisons (plan D6).** All brokers and clients share one fanless MacBook Air and one Docker Desktop VM. That means shared CPU, one virtual disk and correlated failures. The numbers compare configurations measured in the same environment (classic vs quorum, confirms on/off, single vs cluster). They are not absolute performance figures for RabbitMQ. Every figure caption says so; see [docs/THREATS_TO_VALIDITY.md](docs/THREATS_TO_VALIDITY.md).

## Results of record

The slides use **one run per configuration** (60 runs across 11 experiments), stored in `results/pilot/`. This is decision DEV-012: the host has no fan, so a 10-hour batch would throttle the CPU and bias the later runs. The full batches with the spec's 3–5 repetitions stay fully runnable (see below). They write to `results/raw/`, which never mixes with the pilot data.

| What | Where |
|---|---|
| Processed tables (`runs.csv`, `configs.csv`, `perftest.csv`, `reliability.csv`, `recovery.csv`, …) | `results/pilot/processed/` |
| Every number quoted on the slides, each with its source cell | `results/pilot/processed/key_numbers.json`, rendered as `slides/numbers.md` |
| Figures (PNG and SVG) and `figures_index.csv` | `results/pilot/figures/` |
| Raw-data checksums (the raw files are not in git) | `results/pilot/raw_manifest.json` |
| Slide deck (12 slides, generated from the key numbers) | `slides/deck.md` → `make slides` → `slides/deck.pdf` |
| Validation: PerfTest cross-check, calibration | `docs/evidence/crosscheck.md`, `results/calibration.json` |
| Acceptance evidence per build phase | `docs/evidence/phase-*.txt` |

## Prerequisites

- macOS or Linux with **Docker Desktop** (Compose v2), **GNU make** and **git**. Everything else runs in containers (Python 3.15, aio-pika, PerfTest, Marp).
- Docker VM with **≥ 8 CPUs and ≥ 10 GiB RAM** for the default preset. Check with `make doctor`.
- For long runs: AC power, Low Power Mode off, no other heavy apps. Batches run under `caffeinate`.

### Resource preset (`.env`, frozen for all results)

| Variable | Value | Meaning |
|---|---|---|
| `BROKER_CPUS` / `BROKER_MEM` | 1.5 / 2g | per broker container (single node and each cluster node alike) |
| `BENCH_CPUS` / `BENCH_MEM` | 3 / 3g | the client container (producers, consumers, sampler) |
| `RATE_SCALE` | 1.0 | multiplies every `rate_total`; use 0.6 on a 6–7-CPU Docker VM (plan §3.4) |

`make init` copies `.env.example` to `.env`. Results measured with different presets must not be mixed.

## Quick start

```bash
git clone <this repository> && cd rabbitmq-eval
```

```bash
make reproduce-quick
```

`make reproduce-quick` runs `init build`, then the single-node smoke test, then the 3-node cluster smoke test (with `down wipe` between topologies), then `analyze figures`. It takes about 15 minutes and checks that the whole tool chain works on your machine.

```bash
make test
```

`make test` runs the unit and end-to-end tests inside the bench container. They never touch a running broker.

### Running experiments

| Command | What it does |
|---|---|
| `make up-single` / `make up-cluster` | start 1 or 3 brokers plus the bench container. **Switching topology needs `make down wipe` first.** |
| `make run EXP=experiments/<spec>.yaml` | run one spec with its repetitions into `results/raw/` (resumable; finished runs are skipped) |
| `make pilot-single` / `pilot-faults` / `pilot-cluster` | one run per configuration into `results/pilot/` (the results of record) |
| `make all-experiments BATCH=A\|B\|C` | the full batches: A = single-node E1–E3, B = single-node faults E5/E7, C = cluster E1/E2/E6 |
| `make analyze figures` | raw runs → `results/processed/` tables and `key_numbers.json` → `results/figures/` |
| `make pilot-analyze` | the same for `results/pilot/`, plus `slides/numbers.md` |
| `make slides` | render `slides/deck.template.md` with the key numbers → `slides/deck.pdf` |
| `make reproduce` | everything at full repetitions (about 10+ hours): smoke, calibration, batches A–C, analysis, deck |

A failed run is never re-run silently. Diagnose it first ([docs/RUN_FAILURE_PLAYBOOK.md](docs/RUN_FAILURE_PLAYBOOK.md)), then retry it explicitly:

```bash
make run EXP="--retry-failed --note '<diagnosis>' experiments/<spec>.yaml"
```

## The experiments

| ID | Spec(s) | Question |
|---|---|---|
| E1 | `e1_peak_throughput_{single,cluster3}` | Peak throughput by size, queue type and persistence (RabbitMQ PerfTest) |
| E2 | `e2_latency_vs_load_{single,cluster3}` | Latency percentiles vs offered load; highest sustainable rate |
| E3 | `e3_burst_overload_single`, `e3_concurrency_single`, `e3_disk_alarm_single` | 5× bursts, sustained overload, producer/consumer counts, disk-full alarm (F7) |
| E5 | `e5_broker_crash_single` | SIGKILL the broker (F1): loss by queue type × persistence × confirms |
| E6 | `e6_leader_kill_cluster3`, `e6_quorum_loss_cluster3` | Kill the queue's node (F3); lose the quorum majority (F5) |
| E7 | `e7_consumer_crash_single` | Crash a consumer holding prefetched messages (F6) |

The metric definitions (throughput windows, nearest-rank percentiles, the reliability buckets lost / unknown / duplicates, recovery R1–R4, flags and run validity) are in plan §5. The code that implements them is in `src/rmqbench/metrics/`.

## Directory map

```
compose/        Docker Compose files: base (bench), single, cluster, toxiproxy, monitoring
docker/         RabbitMQ config (90-bench-base.conf, advanced.config), bench image, pinned versions
experiments/    one YAML spec per experiment (grid, workload, phases, fault steps)
src/rmqbench/   harness: workload/ (producers, consumers), orchestrator, faults/, collect/ (sampler,
                meta, events), metrics/ (§5), plots/ (§6.4), key_numbers, demo dashboard, cli
tests/          unit/, e2e/ (no broker), integration/ (smoke, needs a broker), fixtures/
scripts/        overnight batches, host info, raw archive, evidence scripts
results/        calibration.json, pilot/ (results of record), raw/ + processed/ + figures/ (full batches),
                demo/ (recorded demo runs), logs/
slides/         deck.template.md (edit this), deck.md (generated), theme.css, numbers.md, assets/
docs/           DEVIATIONS, WORKLOG, THREATS_TO_VALIDITY, RUN_FAILURE_PLAYBOOK, evidence/
tools/demo.py   entry point of the live demo dashboard
```

## How to read a run directory

Each run lives in `results/<tree>/<experiment>/<config_id>/rep<k>/`.

| File | Contents |
|---|---|
| `meta.json` | the resolved configuration; software versions and image digests; git commit; host and Docker VM; broker config hashes; the run's timing marks (`t_start`, `t_fault`, `producers_stop`, drain); status, flags and drain result |
| `run_complete.json` | written last: `status`, `flags`, `drain_status`, `valid` (a run without it did not finish) |
| `producer-<i>.parquet` | one row per message sent: `seq`, intended / send / confirm time (monotonic ns), outcome (1 acked, 2 nacked, 3 unknown, 4 unconfirmed, 5 returned) |
| `consumer-<i>.part<k>.parquet` | one row per delivery: producer and `seq`, send and receive time, `redelivered`. `part1` is a restarted consumer |
| `events-*.jsonl` | timestamped events: phases, fault steps, connection lost/restored, consumer cancel and resubscribe |
| `queue_samples.csv`, `node_samples.csv`, `container_stats.csv` | 1 Hz sampler: queue depth (Prometheus), node alarms and memory, CPU and memory per container |
| `worker_stats-<role><i>.csv` | 1 Hz per worker: CPU, event-loop lag, pacer lag, in-flight, counters |
| `broker-<node>.log` | the broker's log at the end of the run |

To recompute everything from raw data, run `rmqbench analyze --raw <tree> --out <dir>`. Joining the producer and consumer parquet files on `(producer_id, seq)` gives the per-message fate; the Phase 5 evidence spot-checks one message by hand this way.

## Live demo (about 6 minutes; plan §6.7)

Prepare it about 30 minutes before you present:

```bash
make down && make up-demo
```

```bash
make demo
```

`make up-demo` starts the 3-node cluster plus Prometheus and Grafana (http://localhost:3000). `make demo` runs `experiments/demo_failover_cluster3.yaml`: a quorum queue at 2,000 msg/s. The terminal dashboard shows the node states, published vs consumed msg/s, latency and the message counters. **Press ENTER to kill the queue leader**; without ENTER it fires by itself after 60 s. At the end it prints the §5 result: outage, recovery, lost, duplicates and unknown. Each run is kept in `results/demo/<utc>/`, and `results/demo/latest` points at the run to replay.

Fallbacks, if something fails (decide within 10 seconds):

1. Run `make demo-replay`. It replays `results/demo/latest` at real speed; ENTER triggers the recorded kill. It needs only the bench container, so the brokers can be down.
2. Play `slides/assets/demo_fallback.mp4`, a screen recording of a successful demo. **You record this yourself:** run `make demo-replay` in a large terminal and record the screen (macOS: ⇧⌘5 → Record Selected Portion).
3. Show the static figures `fig_fault_timeline_e6_*` and `fig_reliability_table`, and narrate.

## Development

- `make test` runs about 360 tests: §7.1 metric tests on synthetic runs, and orchestration with mocks. `pytest -m integration` runs the smoke tests against a live broker.
- Code changes in the measurement path (`workload/`, `orchestrator.py`, `environment.py`, `collect/`, broker config) invalidate comparisons with earlier runs. `meta.json` records the git commit, and `rmqbench analyze` warns when an experiment mixes commits.
- History and decisions are in [docs/WORKLOG.md](docs/WORKLOG.md).
