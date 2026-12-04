# rabbitmq-eval

**A reproducible benchmark of how RabbitMQ behaves under load, and what happens to every message when a broker, a node, a consumer or a disk fails.**

![RabbitMQ 4.4.1](https://img.shields.io/badge/RabbitMQ-4.4.1-FF6600?logo=rabbitmq&logoColor=white)
![Python 3.15](https://img.shields.io/badge/Python-3.15-3776AB?logo=python&logoColor=white)
![Docker Compose v2](https://img.shields.io/badge/Docker_Compose-v2-2496ED?logo=docker&logoColor=white)
![PerfTest 2.26.0](https://img.shields.io/badge/PerfTest-2.26.0-555555)
![Pilot runs 60/60 valid](https://img.shields.io/badge/pilot_runs-60%2F60_valid-2E7D32)

[Results](#results) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Data layout](#how-the-data-is-organised) · [Experiments](#the-experiments) · [Live demo](#live-demo) · [Further reading](#further-reading)

<table>
  <tr>
    <td align="center" valign="top" width="25%"><h3>1.9×</h3>classic vs quorum throughput<br><sub>one node, 1 KB, persistent</sub></td>
    <td align="center" valign="top" width="25%"><h3>42%</h3>of one node's throughput<br><sub>3-node quorum queue, 1 KB</sub></td>
    <td align="center" valign="top" width="25%"><h3>0</h3>confirmed messages lost<br><sub>in all 60 runs, 5 fault scenarios</sub></td>
    <td align="center" valign="top" width="25%"><h3>32.3 s</h3>classic queue offline when its node dies<br><sub>a quorum queue fails over</sub></td>
  </tr>
</table>

> [!IMPORTANT]
> **Read the numbers as relative comparisons.** Every broker and client shares one fanless MacBook Air and one Docker Desktop VM, and each configuration was measured once. The numbers compare configurations measured in the same environment (classic vs quorum, confirms on vs off, one node vs three). They are not absolute performance figures for RabbitMQ. See [What limits these numbers](#what-limits-these-numbers).

## Where to start

| I want to… | Go to |
|---|---|
| See what the project found | [Results](#results) |
| Check that it runs on my machine (about 15 min) | [Quick start](#quick-start) |
| Run a single experiment | [Running experiments](#running-experiments) |
| Understand where the data lives and which files are in git | [How the data is organised](#how-the-data-is-organised) |
| Present the live failover demo | [Live demo](#live-demo) |
| Change the code | [Development](#development) |

---

## Results

The results of record are a **pilot**: every configuration run once. That's **60 runs across 11 experiments, all 60 valid**. A fanless laptop throttles during a 10-hour batch, which would bias the later runs, so the full 3–5-repetition batches are kept runnable but separate.

**Key findings**

- **Replication costs throughput.** On one node, with persistent 1 KB messages, a classic queue moves 38,548 msg/s and a quorum queue 20,559 (1.9×). A 3-node quorum queue reaches 8,658 msg/s, which is 42% of one node.
- **One node keeps latency low; the cluster hits a knee early.** On one node, p99 stays around 60 ms or less at every load up to 8,000 msg/s, for both queue types (no knee found). The 3-node quorum queue sustains only 1,000 msg/s: p99 is 18 ms there and 1.0 s at 2,000 msg/s.
- **Bursts are absorbed; sustained overload builds a queue.** A 5× burst keeps the classic queue's p99 at 22 ms. Sustained overload grows a backlog and p99 reaches 50.6 s. A full disk blocks publishers for about 20 s and loses nothing.
- **With publisher confirms, nothing confirmed is lost.** After a broker SIGKILL, clients are back after 21.6 s with 0 lost. Without confirms, 4 messages are never delivered and the producer can't know. A classic queue is unavailable for 32.3 s when its node dies, while a quorum queue fails over.
- **A crashed consumer costs redeliveries, not messages.** Its 100 prefetched messages (prefetch = 100) are redelivered, with 0 lost and 0 duplicates.

<table>
  <tr>
    <td width="50%"><img src="results/pilot/figures/fig_e1_peak_throughput_by_size.png" alt="Peak throughput by message size, classic vs quorum"><br><sub><b>E1:</b> peak throughput by message size, classic vs quorum queue.</sub></td>
    <td width="50%"><img src="results/pilot/figures/fig_e2_latency_vs_load.png" alt="Latency percentiles vs offered load"><br><sub><b>E2:</b> latency percentiles as offered load grows.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="results/pilot/figures/fig_fault_timeline_e6_leader_kill_cluster3_classic-kill-home-node.png" alt="Timeline of killing the classic queue's node in a 3-node cluster"><br><sub><b>E6:</b> the classic queue's node is killed. Publishing stops until the node returns.</sub></td>
    <td width="50%"><img src="results/pilot/figures/fig_reliability_table.png" alt="Reliability table: lost, unknown and duplicate messages per fault"><br><sub><b>Reliability:</b> lost, unknown and duplicate messages for every fault run.</sub></td>
  </tr>
</table>

All 24 figures, in PNG and SVG, are in [`results/pilot/figures/`](results/pilot/figures/). Every number above is listed with its source table cell in [`slides/numbers.md`](slides/numbers.md).

<details>
<summary><b>Full pilot numbers</b>: throughput grid, latency by load, and every fault</summary>

<br>

**E1: peak throughput** (msg/s, RabbitMQ PerfTest, median receive rate)

| Message size | Classic, persistent | Classic, transient | Quorum, one node | Quorum, 3 nodes |
|---|--:|--:|--:|--:|
| 128 B | 45,013 | 49,739 | 28,773 | 11,188 |
| 1 KB | 38,548 | 39,723 | 20,559 | 8,658 |
| 16 KB | 20,404 | 10,401 | 11,679 | 3,684 |
| 128 KB | 5,576 | 8,535 | 2,794 | 1,022 |

At 128 KB a classic persistent queue moves 731 MB/s. Each cell is one run, so expect noise.

**E2: end-to-end latency vs offered load** (p50 / p99, 1 KB, 3 producers, 3 consumers)

| Offered load | Classic, one node | Quorum, one node | Quorum, 3 nodes |
|--:|--:|--:|--:|
| 1,000&nbsp;msg/s | 0.60&nbsp;ms / 2.11&nbsp;ms | 0.70&nbsp;ms / 1.48&nbsp;ms | 1.06&nbsp;ms / 18&nbsp;ms |
| 2,000&nbsp;msg/s | 0.33&nbsp;ms / 9.82&nbsp;ms | 0.50&nbsp;ms / 7.53&nbsp;ms | 2.94&nbsp;ms / 1.0&nbsp;s |
| 8,000&nbsp;msg/s | 0.55&nbsp;ms / 25&nbsp;ms | 1.77&nbsp;ms / 60&nbsp;ms | 174&nbsp;ms / 5.7&nbsp;s |
| **Peak sustainable** | 8,000 (no knee found) | 8,000 (no knee found) | **1,000** (fails at 2,000) |

**Faults** (1 KB, 1,000 msg/s, prefetch 100). *Outage* is how long clients saw the failure. *Throughput recovered* is counted from the moment of the fault.

| Fault | Configuration | Outage | Throughput recovered | Lost | Unknown | Duplicates |
|---|---|--:|--:|--:|--:|--:|
| Broker SIGKILL (E5, F1) | classic, persistent, confirms | 21.6 s | 22.0 s | 0 | 17 | 0 |
| | classic, transient, confirms | 22.1 s | 23.0 s | 0 | 20 | 0 |
| | quorum, persistent, confirms | 21.8 s | 22.0 s | 0 | 15 | 1 |
| | any queue, confirms off | – | 22.0–23.0 s | 4 undelivered¹ | 11–14 | 0–1 |
| Queue's node killed (E6, F3) | classic | 32.3 s | 33.0 s | 0 | 0 | 0 |
| | quorum | 4.7 s² | 61.0 s | 0 | 0 | 0 |
| 2 of 3 nodes lost (E6, F5) | quorum | 32.3 s | 32.0 s | 0 | 22,006 | 0 |
| Disk full (E3, F7) | classic / quorum | 20.3 s / 20.0 s | – | 0 / 0 | 4,334 / 4,023 | – |
| Consumer crash (E7, F6) | classic / quorum | none seen by producers | – | 0 / 0 | – | 0 / 0 |

¹ Without confirms nothing is "confirmed", so these count as *undelivered*, not *lost*. The producer has no way to know.
² There's no outage at the kill itself. One 4.7 s stall started 56.4 s later, while the killed node was rejoining, and it didn't appear in a repeat run.
– means the metric doesn't apply or isn't part of the key numbers.

</details>

### What limits these numbers

- **One laptop.** Three brokers and all the clients share one fanless MacBook Air and one Docker VM. Compare configurations with each other; don't read the numbers as absolute.
- **Correlated failures.** All "nodes" share one disk and one CPU, whereas real servers fail independently.
- **Client ceiling.** The Python clients reach 0.21 of PerfTest's rate, so peak throughput (E1) comes from PerfTest, and latency above the clients' limit wasn't measured.
- **fsync.** Docker Desktop's virtual disk may not honour fsync like a server disk, so the durability results are optimistic.
- **One run per configuration.** There are no error bars. For example, the quorum leader-kill stall appeared in one of two runs.
- **Nothing is dropped.** Every run is kept and flagged, and `make all-experiments` repeats each configuration 3–5 times for anyone who wants error bars.

---

## How it works

<p align="center">
  <img src="slides/assets/architecture.svg" alt="Architecture: a bench container with producers, consumers, sampler and fault injector, talking to one or three RabbitMQ nodes inside one Docker VM" width="820">
</p>

Everything runs inside one Docker VM. A **bench container** holds the Python harness: producers, consumers, a 1 Hz sampler and a fault injector that kills containers through the Docker socket. It talks to **one RabbitMQ node or a 3-node cluster**. Each experiment is a YAML spec, and every run follows the same steps:

> wipe and restart brokers → declare queues → 15 s warm-up → measure (and inject the fault) → drain the queues → write `meta.json` and `run_complete.json`

The run's raw logs are then turned into tables, figures and the slide deck:

```mermaid
flowchart TB
    subgraph RUN ["1 · Run"]
        direction LR
        spec["experiments/*.yaml<br/>experiment spec"] --> run(["make run<br/>make pilot-*"]) --> raw["Run folder<br/>Parquet · CSV · JSONL · JSON"]
        raw -. checksums .-> manifest["raw_manifest.json<br/>SHA-256 of every file"]
    end
    subgraph ANALYZE ["2 · Analyze"]
        direction LR
        analyze(["rmqbench analyze"]) --> processed["processed/<br/>*.csv · key_numbers.json"] --> figures["figures/<br/>*.png · *.svg"]
    end
    subgraph PRESENT ["3 · Present"]
        direction LR
        deck["slides/deck.md<br/>numbers.md"] --> pdf["deck.pdf"]
    end
    RUN --> ANALYZE --> PRESENT

    classDef git fill:#D6EAF8,stroke:#0072B2,color:#000
    classDef local fill:#FDEBD0,stroke:#E69F00,color:#000
    classDef built fill:#EEEEEE,stroke:#888888,color:#000,stroke-dasharray:4 3
    class spec,manifest,processed,figures,deck git
    class raw local
    class pdf built
```

<sub>Blue: committed to git. Orange: kept on the machine that ran it (too large for git). Grey dashed: built on demand with `make slides`.</sub>

**Design principles**

- **Open-loop producers.** Messages are sent on a fixed schedule, so a slow broker shows up as higher latency, not as fewer messages sent.
- **Every message is tracked.** Each one is logged when it's sent, confirmed and received. Joining the logs gives each message's fate: lost, unknown or duplicated.
- **Validated against RabbitMQ PerfTest.** The harness and PerfTest agree on rate (2,000 vs 2,001 msg/s for both queue types). The cross-check runs are in [`results/processed/`](results/processed/).
- **Spec-driven and traceable.** One command runs a spec. `meta.json` records versions, image digests, the git commit, host details and the resolved configuration.

---

## How the data is organised

| Path | What's in it | Format | In git? |
|---|---|---|:-:|
| `experiments/` | one spec per experiment | YAML | yes |
| `results/pilot/raw/` | pilot raw runs: 60 runs, 1,215 files, about 320 MB | Parquet, CSV, JSONL, JSON, log | **no** |
| `results/pilot/raw_manifest.json` | SHA-256 of every raw file and of the raw archive | JSON | yes |
| `results/pilot/processed/` | analysis tables (`runs.csv`, `configs.csv`, `reliability.csv`, `recovery.csv`, …) and `key_numbers.json` | CSV, JSON | yes |
| `results/pilot/figures/` | all charts and `figures_index.csv` | PNG, SVG | yes |
| `results/raw/` | full-batch raw runs (3–5 repetitions) | as pilot raw | **no** |
| `results/processed/`, `results/figures/` | full-batch analysis, currently the calibration and PerfTest cross-check runs | CSV, JSON, PNG, SVG | yes |
| `results/archive/` | `.tar.gz` archives of raw trees (`make archive-raw`) | tar.gz | **no** |
| `results/demo/` | recorded live-demo runs | run folders | **no** |
| `slides/deck.pdf`, `slides/deck.html` | the rendered slide deck | PDF, HTML | **no**: `make slides` |

> [!NOTE]
> **The raw data isn't in git.** It's too large. The processed tables and figures are enough to read and check every result. To re-run the analysis on the original pilot data, [open an issue](https://github.com/nickravesh/rabbitmq-eval/issues) to ask for the archive `pilot-raw-20261123T151311Z.tar.gz` (about 290 MB). Its SHA-256 is `archive_sha256` in [`raw_manifest.json`](results/pilot/raw_manifest.json), and every file inside is listed there with its own checksum. Unpack it into `results/pilot/` and run `make pilot-analyze`.

<details>
<summary><b>Inside a run folder</b>: what each file contains</summary>

<br>

Each run lives in `results/<tree>/<experiment>/<config_id>/rep<k>/`, for example `results/pilot/raw/e2_latency_vs_load_single/c03_8972dca5/rep1/`.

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

To recompute everything from raw data, run `rmqbench analyze --raw <tree> --out <dir>`. Joining the producer and consumer Parquet files on `(producer_id, seq)` gives each message's fate.

</details>

<details>
<summary><b>Glossary and metric definitions</b>: queue types, reliability buckets, recovery metrics, fault IDs</summary>

<br>

**RabbitMQ terms**

| Term | Meaning |
|---|---|
| Classic queue | A queue stored on one node (its *home node*). If that node is down, the queue is unavailable. |
| Quorum queue | A queue replicated to several nodes with Raft. It survives losing a minority of nodes, but needs a majority to work. |
| Persistent | Messages are written to disk, not only kept in memory. |
| Publisher confirms | The broker acknowledges each message it has safely accepted, so the producer knows which ones made it. |
| Prefetch | How many unacknowledged messages a consumer may hold at once (100 in the fault runs). |

**Reliability buckets** (whole run, judged after the queues drain)

| Bucket | Rule |
|---|---|
| Lost | Confirmed by the broker but never delivered. Counted only when confirms are on and the drain completed. |
| Unknown | The connection died before the confirm arrived. The producer can't tell whether the broker got it. Never counted as lost. |
| Undelivered (no confirms) | With confirms off: sent but never delivered. |
| Duplicates | Extra deliveries of a message already delivered. |

**Recovery metrics** (fault runs only)

| Metric | Meaning |
|---|---|
| R1: outage | From the first failure clients see until confirms flow again. |
| R2: consume resume | How long deliveries to consumers stalled. |
| R3: throughput recovered | When the consume rate is back to at least 90% of its pre-fault level for 5 seconds in a row. |
| R4: backlog drained | When queue depth is back to its pre-fault level. |

**Other conventions:** percentiles use the nearest-rank method with no interpolation, and p99 needs at least 100 samples. A run is *valid* if it finished cleanly with no unexpected or returned messages and the topology checked out. The code that computes all of these is in [`src/rmqbench/metrics/`](src/rmqbench/metrics/).

**Fault scenarios**

| ID | Fault | Experiment |
|---|---|---|
| F1 | SIGKILL the broker, restart it 20 s later | E5 |
| F3 | Kill the node that hosts the queue (the quorum leader), restart it 30 s later | E6 |
| F5 | Kill 2 of 3 nodes so the quorum queue loses its majority | E6 |
| F6 | Crash a consumer holding 100 prefetched messages | E7 |
| F7 | Trigger the disk-full alarm for 20 s | E3 |

F2, F4, F8 and F9 (graceful restart, follower kill, network faults, partitions) are optional extras in the plan and weren't run.

</details>

---

## Quick start

**You need:**

- [ ] macOS or Linux with **Docker Desktop** (Compose v2), **GNU make** and **git**. Everything else (Python 3.15, aio-pika, PerfTest, Marp) runs in containers.
- [ ] A Docker VM with **at least 8 CPUs and 10 GiB RAM** for the default resource preset.
- [ ] For long runs: AC power, Low Power Mode off, no other heavy apps.

**Then:**

1. Clone the repository.

   ```bash
   git clone https://github.com/nickravesh/rabbitmq-eval.git && cd rabbitmq-eval
   ```

2. Check that Docker has enough CPU and memory.

   ```bash
   make doctor
   ```

3. Build everything, run the single-node and 3-node smoke tests, and analyze them. This takes about 15 minutes.

   ```bash
   make reproduce-quick
   ```

4. Run the unit and end-to-end tests. They run inside the bench container and never touch a broker.

   ```bash
   make test
   ```

If all four steps pass, the whole tool chain works on your machine.

<details>
<summary><b>Resource preset</b> (<code>.env</code>, frozen for all results)</summary>

<br>

`make init` (run by `make reproduce-quick`) copies `.env.example` to `.env`. Never mix results measured with different presets.

| Variable | Value | Meaning |
|---|---|---|
| `BROKER_CPUS` / `BROKER_MEM` | 1.5 / 2g | per broker container (the single node and each cluster node) |
| `BENCH_CPUS` / `BENCH_MEM` | 3 / 3g | the client container (producers, consumers, sampler) |
| `RATE_SCALE` | 1.0 | multiplies every target rate; use 0.6 on a Docker VM with 6–7 CPUs |

</details>

---

## Running experiments

Three commands cover most work:

```bash
make down wipe up-single
```

```bash
make run EXP=experiments/e5_broker_crash_single.yaml
```

```bash
make analyze figures
```

The first starts one broker and the bench container (`up-cluster` starts three). The second runs a spec with all its repetitions into `results/raw/`; it's resumable and skips finished runs. The third turns `results/raw/` into tables and figures under `results/processed/` and `results/figures/`.

> [!WARNING]
> **Switching between one node and the cluster needs `make down wipe` first.** A single node won't boot on a cluster's data volume.

> [!CAUTION]
> **A failed run is never re-run silently.** It stays on disk with its logs. Diagnose it first: check `run_complete.json` for status and flags, then the `events-*.jsonl` timeline, `worker_stats-*.csv` (client CPU and lag) and the broker log in its run folder. Then retry it explicitly, with your diagnosis as the note:
> ```bash
> make run EXP="--retry-failed --note '<diagnosis>' experiments/<spec>.yaml"
> ```

<details>
<summary><b>All make commands</b></summary>

<br>

| Group | Command | What it does |
|---|---|---|
| Setup | `make init` | copy `.env.example` to `.env` (keeps an existing one) |
| | `make doctor` | check Docker is running and has enough CPU and memory |
| | `make build` | build the bench image |
| | `make verify-images` | pull every pinned image and record its digest |
| | `make lock` | regenerate `uv.lock` |
| | `make check-clock` | check the monotonic clock inside Docker |
| Environment | `make up-single` / `make up-cluster` | start 1 or 3 brokers plus the bench container |
| | `make up-single-net` | single node behind Toxiproxy (for network faults) |
| | `make up-demo` | 3-node cluster plus Prometheus and Grafana |
| | `make down` / `make wipe` | stop every container / delete the broker data volumes |
| | `make shell` | open a shell in the bench container |
| Run | `make smoke` / `make smoke-cluster` | smoke test on one node / on the cluster |
| | `make calibrate` | find the highest clean rate per producer |
| | `make crosscheck` | compare the harness with PerfTest |
| | `make run EXP=<spec>` | run one spec into `results/raw/` |
| | `make all-experiments BATCH=A\|B\|C` | full batches: A = single-node E1–E3, B = single-node faults E5/E7, C = cluster E1/E2/E6 |
| | `make pilot-single` / `pilot-faults` / `pilot-cluster` | one run per configuration into `results/pilot/` (the results of record) |
| Analysis | `make analyze figures` | `results/raw/` → `results/processed/` and `results/figures/` |
| | `make pilot-analyze` | the same for `results/pilot/`, plus `slides/numbers.md` |
| | `make slides` | render `slides/deck.template.md` with the key numbers → `slides/deck.pdf` and `deck.html` |
| | `make archive-raw RAW=<tree>` | checksum a raw tree into `raw_manifest.json` and pack it into `results/archive/` |
| Reproduce | `make reproduce-quick` | build, both smoke tests, analysis (about 15 min) |
| | `make reproduce` | everything at full repetitions: smoke, calibration, batches A–C, analysis, deck (10+ hours) |
| Demo | `make demo` / `make demo-replay` | live failover demo / replay a recorded one |
| Tests | `make test` | unit and end-to-end tests (no broker needed) |

</details>

---

## The experiments

| ID | Question | Setup | Fault | Spec(s) | Pilot runs |
|---|---|---|---|---|--:|
| E1 | Peak throughput by message size, queue type and persistence (RabbitMQ PerfTest) | one node, 3 nodes | – | `e1_peak_throughput_{single,cluster3}` | 12 + 4 |
| E2 | How latency grows with offered load (500 to 8,000 msg/s); highest sustainable rate | one node, 3 nodes | – | `e2_latency_vs_load_{single,cluster3}` | 14 + 7 |
| E3 | 5× bursts, sustained overload, producer and consumer counts, full disk | one node | F7 | `e3_burst_overload_single`, `e3_concurrency_single`, `e3_disk_alarm_single` | 4 + 6 + 2 |
| E5 | Broker crash: what survives, by queue type × persistence × confirms | one node | F1 | `e5_broker_crash_single` | 6 |
| E6 | Kill the queue's node; lose the quorum majority | 3 nodes | F3, F5 | `e6_leader_kill_cluster3`, `e6_quorum_loss_cluster3` | 2 + 1 |
| E7 | Crash a consumer holding prefetched messages | one node | F6 | `e7_consumer_crash_single` | 2 |

Supporting specs: `smoke_single` and `smoke_cluster3` (the gate before any experiment), `calibrate_single`, `crosscheck_*` (comparison with PerfTest) and `demo_failover_cluster3`. Each spec file in [`experiments/`](experiments/) holds its exact grid, workload, phases and fault steps.

---

## Live demo

A 6-minute live version of the E6 failover: a quorum queue carries 2,000 msg/s while you kill its leader. Prepare it about 30 minutes before you present:

```bash
make down && make up-demo
```

```bash
make demo
```

`make up-demo` starts the 3-node cluster plus Prometheus and Grafana (http://localhost:3000). The terminal dashboard shows the node states, published vs consumed msg/s, latency and the message counters. About 25 s in, the dashboard asks you to **press ENTER to kill the queue leader**. If nobody does, the kill fires by itself 60 s later. At the end it prints the outage, recovery, lost, duplicates and unknown counts. Each run is saved in `results/demo/<utc>/`, and `results/demo/latest` points at the run to replay.

<details>
<summary><b>If something fails during the demo</b>: three fallbacks (decide within 10 seconds)</summary>

<br>

1. Run `make demo-replay`. It replays `results/demo/latest` at real speed, and ENTER triggers the recorded kill. It needs only the bench container, so the brokers can be down.
2. Play `slides/assets/demo_fallback.mp4`, a screen recording of a successful demo. **Record this yourself in advance:** run `make demo-replay` in a large terminal and record the screen (on macOS: ⇧⌘5 → Record Selected Portion).
3. Show the static figures `fig_fault_timeline_e6_*` and `fig_reliability_table`, and talk through them.

</details>

---

## Repository layout

```
compose/        Docker Compose files: base (bench), single, cluster, toxiproxy, monitoring
docker/         RabbitMQ config, the bench image, pinned image versions (versions.env)
experiments/    one YAML spec per experiment: grid, workload, phases, fault steps
src/rmqbench/   the harness: workload/ (producers, consumers), orchestrator, faults/,
                collect/ (sampler, meta, events), metrics/, plots/, key numbers, demo, CLI
tests/          unit/, e2e/ (no broker needed), integration/ (needs a broker), fixtures/
scripts/        overnight batches, host info, raw archive, evidence scripts
results/        pilot/ (results of record), raw/ + processed/ + figures/ (full batches),
                calibration.json, demo/, archive/
slides/         deck.template.md (edit this), deck.md (generated), theme.css, numbers.md
monitoring/     Prometheus config and Grafana dashboards for the demo
tools/demo.py   entry point of the live demo dashboard
```

---

## Further reading

| File | Read it when you want… |
|---|---|
| [slides/numbers.md](slides/numbers.md) | every number on the slides, with the table cell it comes from |
| [slides/deck.md](slides/deck.md) | the 12-slide deck as text, including the speaker notes |
| [results/pilot/processed/](results/pilot/processed/) | the analysis tables behind every result (CSV) |
| [results/pilot/figures/figures_index.csv](results/pilot/figures/figures_index.csv) | a list of every figure and what it shows |
| [experiments/](experiments/) | the exact configuration of every experiment |
| [src/rmqbench/metrics/](src/rmqbench/metrics/) | how each metric is computed |
| [results/COMMIT_IDS.md](results/COMMIT_IDS.md) | to match a commit ID recorded in a results file before 2026-12-03 to a commit in this repository |

---

## Development

- `make test` runs the unit tests (metric tests on synthetic runs) and the end-to-end orchestration tests with mocks. `pytest -m integration` runs the smoke tests against a live broker.
- Lint with ruff (line length 100). It's installed in the bench container: `docker exec bench ruff check src tests`.
- **Changes in the measurement path** (`workload/`, `orchestrator.py`, `environment.py`, `collect/`, broker config) make new runs incomparable with earlier ones. `meta.json` records the git commit, and `rmqbench analyze` warns when an experiment mixes commits.

## Contributing

Issues and pull requests are welcome.

1. Open an issue first to discuss anything bigger than a small fix.
2. Keep measurement-path changes in their own pull request, and say which results they invalidate.
3. Run `make test` before you push.

## License

No license has been chosen yet. Until a `LICENSE` file is added, all rights are reserved.
