> **Superseded (2026-11-22).** This guide was written by the previous tool and misstated the Phase 3
> scope and test counts. The authoritative sources are `implementation-plan.md` (§8 build order),
> `docs/WORKLOG.md` and `docs/DEVIATIONS.md`. Current state: tag `phase-3`; next is Phase 4
> (E1–E3 specs, pilots, figures).

# Resume Guide: rabbitmq-eval

> **Status at Pause (2026-11-22):**
> - **Milestone:** Phase 2 Complete & Certified.
> - **Git Commit:** `9d28c51` (`feat(m2): run orchestration, broker lifecycle, fault injection, and smoke gates (phase-2)`)
> - **Git Tags:** `phase-0`, `phase-1`, `phase-2` (HEAD is cleanly aligned with `phase-2`)
> - **Working Tree:** Clean (zero uncommitted changes, zero untracked files).
> - **Next Phase to Implement:** **Phase 3** (Analysis Pipeline, Metrics Calculation & CLI Summary).

---

## 1. Executive Summary & Verification State

This project builds a reproducible benchmark and evaluation harness for **RabbitMQ 4.4.1** under Python 3.15.2, following the binding design and integrity requirements in [`implementation-plan.md`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/implementation-plan.md).

### Completed and Verified Phases
1. **Phase 0 — Reproducible Environment & Foundation**
   - **Tag:** `phase-0` (commit `6537632` / merged on master)
   - **Evidence:** [`docs/evidence/phase-0.txt`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/evidence/phase-0.txt) (82 KB), [`docs/evidence/images.txt`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/evidence/images.txt)
   - **Key Artifacts:** Pinned dependencies (`pyproject.toml`, `uv.lock`, `docker/versions.env`), Dockerfiles, Compose topologies (`base.yaml`, `single.yaml`, `cluster.yaml`, `monitoring.yaml`, `toxiproxy.yaml`), Prometheus & Grafana dashboards, monotonic clock probe (`scripts/check_clock.sh`), host doctor (`scripts/doctor_host.sh`), frozen hardware preset Row 1 in `.env`.
   - **Audit:** Passed unanimous verifier gate and CLEAN forensic audit.

2. **Phase 1 — Workload Core Harness**
   - **Tag:** `phase-1` (commit `f3da6a0`)
   - **Evidence:** [`docs/evidence/phase-1.txt`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/evidence/phase-1.txt) (31 KB)
   - **Key Artifacts:**
     - Zero-allocation 36-byte binary wire codec (`src/rmqbench/workload/codec.py`) conforming to `>4sBBHQQQI`.
     - Open-loop token bucket pacer with linear ramping and outage slot-dropping without catch-up bursting (`pacing.py`).
     - In-memory columnar Parquet event recorder (`logs.py`) with closed 17-event set.
     - Raw deterministic AMQP connection link with 250ms reconnect loop and 5s heartbeat (`link.py`).
     - Real-time worker telemetry capturing CPU %, loop lag p99, and in-flight tracking (`stats.py`).
     - Multiprocessing synchronization primitives (`control.py`).
     - Producer with publisher confirms and bounded in-flight semaphore (`producer.py`).
     - Consumer enforcing "record-first, then ack" sequence and crash partition flush (`consumer.py`).
     - Live dev verification script (`scripts/dev_run.py`) passing classic, quorum, broker kill, and consumer crash scenarios (zero loss, zero duplicates).
   - **Audit:** 5/5 passes, CLEAN forensic audit, regression tests added for `PublishError` handling.

3. **Phase 2 — Run Orchestration, Broker Lifecycle & Smoke Gates**
   - **Tag:** `phase-2` (commit `9d28c51`)
   - **Evidence:** [`docs/evidence/phase-2.txt`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/evidence/phase-2.txt) (31 KB)
   - **Key Artifacts:**
     - Strict Pydantic spec schema with `extra="forbid"` (`src/rmqbench/spec.py`).
     - Cartesian grid expansion with variant merging and rate scaling (`src/rmqbench/grid.py`).
     - Randomized complete block planner emitting explicit execution `order` per D14 (`src/rmqbench/plan.py`).
     - Broker environment management wiping containers and volumes per D13 (`src/rmqbench/environment.py`).
     - Dynamic Docker fault injector supporting kill, stop, restart, pause, unpause, toxiproxy partitions, and disk limit alarms (`src/rmqbench/faults/`).
     - Background 1 Hz telemetry sampler recording queue, node, and container stats to CSV (`src/rmqbench/collect/sampler.py`).
     - Schema-compliant metadata manifest assembly (`src/rmqbench/collect/meta.py`).
     - 10-step run lifecycle orchestrator (`src/rmqbench/orchestrator.py`).
     - Resumable batch runner enforcing `--retry-failed` with mandatory written `--note` (`src/rmqbench/runner.py`, `batch.py`).
     - Typer CLI (`src/rmqbench/cli.py`): `doctor`, `validate-spec`, `plan`, `run`.
     - Live smoke verification gates passed twice consecutively (`make smoke` single-node classic & quorum; `make smoke-cluster` 3-node cluster quorum failover with leader kill/recovery).
   - **Audit:** Unanimous pass across all 5 independent verifiers (Reviewer 1, Reviewer 2, Challenger 1, Challenger 2, and Forensic Auditor CLEAN).

4. **Testing Inventory**
   - **307 / 307 tests passing** inside the bench Docker container in ~4.5 seconds.
   - Zero stubs, zero mocks, zero fake benchmarks.

---

## 2. In-Scope vs. Out-of-Scope (Binding Guidelines)

### IN SCOPE (To Be Completed in Subsequent Turns):
- **Phase 3:** Analysis pipeline, metrics calculation (§5 T1–T4, L1–L9, Q1–Q4, C1–C3, R1–R4, S1–S3), CLI summary (`rmqbench summarize`, `rmqbench compare`), unit tests with synthetic data (§7.1), evidence in `docs/evidence/phase-3.txt`, tag `phase-3`.
- **Phase 4:** PerfTest cross-check harness, comparator parser, calibration (§7.3, §7.5), evidence in `docs/evidence/phase-4.txt`, tag `phase-4`.
- **Phase 5:** 1-rep pilots of every experiment spec (`experiments/*.yaml`), validation of all raw data artifacts, evidence in `docs/evidence/phase-5.txt`, tag `phase-5`.
- **Phase 7 (CODE ONLY):**
  - `tools/demo.py` (live terminal dashboard and replay mode).
  - Marp presentation skeleton (`slides/deck.md`, `theme.css`).
  - Architecture diagram (`architecture.svg`).
  - `README.md`.
  - `docs/THREATS_TO_VALIDITY.md` and `docs/RUN_FAILURE_PLAYBOOK.md` (already drafted/present, verify completeness).

### STRICTLY OUT OF SCOPE (Do NOT Do):
- **Phase 6:** Full experiment batches (the user will run `make all-experiments` themselves).
- Filling slides with results, producing final figures from full data, recording the demo fallback video, fresh-clone reproduction test.
- Phase 5S stretch items (F2, F4, E4, E8, F9) — implement spec files only if time permits; do not execute.

---

## 3. How to Resume (Step-by-Step Guide for a Fresh Session)

When picking up the project in ~6 days:

### Step 1: Verify the Environment & Sanity
Run these commands from the repository root on the host:
```bash
# 1. Check git status and current tag (must be phase-2, clean tree)
git status
git describe --tags --exact-match HEAD

# 2. Check monotonic clock inside Docker
./scripts/check_clock.sh

# 3. Run the full test suite in the bench container (must report 307 passed)
make test
```

### Step 2: Review Relevant Plan Sections
Read the following sections in [`implementation-plan.md`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/implementation-plan.md):
- **§5 Metrics & Derived Quantities:**
  - §5.1 Throughput ($T_1$–$T_4$)
  - §5.2 Latency ($L_1$–$L_9$, nearest-rank percentiles per D16)
  - §5.3 Queue Dynamics ($Q_1$–$Q_4$)
  - §5.4 Cluster / High Availability ($C_1$–$C_3$)
  - §5.5 Recovery & Fault Resilience ($R_1$–$R_4$)
  - §5.6 Resource Efficiency ($S_1$–$S_3$)
- **§8 Phase 3 Checklist:**
  - `src/rmqbench/analysis/metrics.py` (calculates all §5 metrics).
  - `src/rmqbench/analysis/load.py` (loads and joins Parquet and CSVs).
  - `src/rmqbench/analysis/summary.py` (produces run summary tables).
  - `src/rmqbench/analysis/export.py` (exports summary to JSON/CSV).
  - CLI `rmqbench summarize <run_dir>` and `rmqbench compare <dir1> <dir2>`.
  - Unit tests in `tests/unit/test_metrics.py` using synthetic datasets (§7.1).
  - Verification run against existing Phase 2 smoke data in `results/raw/smoke_single/`.
  - Save output to `docs/evidence/phase-3.txt`.
  - Git commit and tag `phase-3`.

### Step 3: Implement Phase 3 Modules
1. **Metrics Engine (`src/rmqbench/analysis/metrics.py`):**
   - Implement pure functions for throughput, nearest-rank latency percentiles, queue backlog delta, failover recovery times, and CPU/memory efficiency.
2. **Data Loader (`src/rmqbench/analysis/load.py`):**
   - Efficiently load `events-producer*.parquet`, `events-consumer*.parquet`, `queue_samples.csv`, `node_samples.csv`, `container_stats.csv`, and `meta.json`.
3. **CLI Integration (`src/rmqbench/cli.py`):**
   - Add `summarize` and `compare` commands.
4. **Unit Tests (`tests/unit/test_metrics.py`):**
   - Test every metric calculation with deterministic synthetic arrays (synthetic data allowed strictly per §7.1).
5. **Phase 3 Acceptance & Evidence:**
   - Run acceptance checks on the smoke runs in `results/raw/`.
   - Record outputs to `docs/evidence/phase-3.txt`.
   - Update `docs/WORKLOG.md`.
   - Commit and tag `phase-3`.

---

## 4. Architectural Rules & Binding Decisions Summary

- **Design Decisions D1–D24 & §1.1 Non-Negotiables:**
  - D1: Fixed 250ms reconnect backoff, 5s heartbeat, round-robin failover, no `connect_robust`.
  - D2: Strict record-first-then-ack flow for consumers.
  - D3: 36-byte big-endian binary message header (`>4sBBHQQQI`).
  - D4: Closed 17-event set logged with nanosecond monotonic timestamps.
  - D5: Columnar in-memory buffers flushing to ZSTD-compressed Parquet.
  - D13: Fresh broker environment reset between runs with volume wipe using throwaway container.
  - D14: Complete randomized block planning with explicit deterministic `order`.
  - D16: Nearest-rank percentile formula $\lceil P/100 \times N \rceil$ for latency.
  - §7.7: `--retry-failed` strictly requires a written `--note`, archiving the failed directory to `<dir>.failed-<n>`.
- **Recorded Deviations (`docs/DEVIATIONS.md`):**
  - DEV-001: Standard Tab indentation in Makefile (macOS GNU Make 3.81 compatibility).
  - DEV-002: Inclusion of `curl` and `procps` in `docker/bench.Dockerfile`.
  - DEV-003: Quorum queue dashboard filename mapping (`RabbitMQ-Quorum-Queues-Raft.json`).

---

## 5. Key File Locations

- **Specification & Implementation Plan:** [`implementation-plan.md`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/implementation-plan.md)
- **Work Log:** [`docs/WORKLOG.md`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/WORKLOG.md)
- **Deviations:** [`docs/DEVIATIONS.md`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/DEVIATIONS.md)
- **Evidence Archive:** [`docs/evidence/`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/docs/evidence/) (`phase-0.txt`, `phase-1.txt`, `phase-2.txt`, `images.txt`)
- **Docker Compose Definitions:** [`compose/`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/compose/) (`base.yaml`, `single.yaml`, `cluster.yaml`, `monitoring.yaml`, `toxiproxy.yaml`)
- **Core Library Package:** [`src/rmqbench/`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/src/rmqbench/)
- **Test Suites:** [`tests/`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/tests/) (`unit/`, `integration/`, `e2e/`)
- **Raw Smoke Benchmark Results:** [`results/raw/`](file:///Users/ali/Documents/Programming/MyGitHub/rabbitmq-eval/results/raw/)
