# Threats to Validity

This document outlines the known threats to validity in the `rabbitmq-eval` benchmark suite and details how each threat is addressed, mitigated, and enforced.

## 1. Timing, Clocks, and Pacing

### Coordinated Omission
- **Threat**: Closed-loop generators wait for a response before issuing the next message. During broker backpressure, queueing delays hide behind stalled send calls, systematically under-reporting true latency.
- **Mitigation**: The harness uses an open-loop `Pacer` yielding intended timestamps ($t_{\text{intended}}$). Each message records both $t_{\text{intended}}$ and actual dispatch $t_{\text{send}}$. Secondary coordinated omission latency series ($\text{lat\_co}$) are calculated and validated in tests P1–P3 and L4.

### Wall-Clock vs. Monotonic Clocks
- **Threat**: Wall-clock time (`time.time()`) is subject to NTP adjustments, daylight saving shifts, and virtualization step jumps, producing negative or corrupted latency measurements.
- **Mitigation**: Strictly `time.monotonic_ns()` is used for all timestamping across publishers, consumers, and event logs. The `check-clock` target verifies that the shared Linux kernel monotonic clock aligns with `/proc/uptime` within 2.0 seconds across containers.

## 2. Benchmark Harness and Protocol Artifacts

### Artificial Duplicate Generation
- **Threat**: Harnesses that automatically retry publishes on timeouts or connection drops risk producing duplicates, masking broker characteristics.
- **Mitigation**: The harness does NOT retry publishes. If an in-flight publish is interrupted by an outage, its outcome is logged as `UNKNOWN` ($t_{\text{confirm}}=0$).

### Premature Loss Accounting
- **Threat**: Evaluating message loss immediately after the measurement window mislabels backlog in transit as lost messages.
- **Mitigation**: Message loss and delivery accounting are strictly evaluated after the drain phase completes and the queue is completely emptied.

### Consumer Crash Ordering (Record First, Ack Second)
- **Threat**: A consumer acknowledging before persisting delivery state conceals duplicate delivery under crash-recovery scenarios.
- **Mitigation**: Consumers record message metadata into `DeliveryLog` first, and issue AMQP acknowledgments second. This ensures that consumer crashes trigger the exact re-queueing and redelivery behavior specified in F6.

## 3. Virtualization and Environmental Constraints

### Single-Machine Correlated Failures
- **Threat**: Single-host Docker virtualization shares CPU, memory, storage controller, and Linux kernel across all cluster nodes. Failures are not independent, and fsync behavior inside Docker VM differs from bare-metal disk controllers.
- **Mitigation**: Findings are scoped to single-host containerized evaluations. Cluster partition tests (e.g., F9) are documented explicitly as network isolation within a single Docker bridge network.

### Docker VM Resource Fluctuations
- **Threat**: Background host processes or changes in Docker Desktop VM allocations can alter baseline performance between experiment runs.
- **Mitigation**: Host hygiene checks in `scripts/doctor_host.sh` verify AC power, absence of low power mode, and sleep prevention (`caffeinate`). Docker VM CPU and memory total allocations are captured in `meta.json` (`meta.host.docker_vm`).

## 4. Statistical Hygiene and Data Integrity

### Percentile Averaging Fallacy
- **Threat**: Averaging percentiles (e.g., mean of p99 across repetitions) is statistically invalid.
- **Mitigation**: Percentiles are computed per-run using exact nearest-rank formulas. Repetitions are aggregated using medians of percentiles, and aggregate CDFs pool raw samples across repetitions.

### Silent Cherry-Picking
- **Threat**: Silently discarding failed runs or repeating runs until a desired number is reached invalidates benchmark integrity.
- **Mitigation**: Failed runs are preserved in `*.failed-<n>` directories. Re-running requires `rmqbench run --retry-failed --note "<diagnosis>"`, and all retry notes are permanently recorded in `results/raw/<exp>/retry_notes.jsonl`.

## 5. Repetitions and Host Thermals

### One Repetition per Configuration (DEV-012)
- **Threat**: Each configuration is measured once, so run-to-run variability is not observed; a transient disturbance (background process, thermal state) changes a data point without being detected.
- **Mitigation**: Randomized configuration order within the repetition spreads drift across configurations; every run carries `client_limited` / `bench_cpu_saturated` flags and full resource samples; figures state "n = 1 per point". Differences between configurations smaller than the noise seen in the smoke and cross-check repetitions (e.g. classic 1P/1C p50 0.345–0.369 ms over 3 reps) are not interpreted.

### Fanless Host (MacBook Air M4) — Thermal Throttling
- **Threat**: Without active cooling the SoC lowers its clock under sustained load, so later runs in a long session can be slower for reasons unrelated to RabbitMQ.
- **Mitigation**: Pilot sessions are kept to about one hour (single-node, single-node faults and cluster run separately), 10 s cooldown after every run, AC power and `caffeinate` checked by `scripts/doctor_host.sh`; `meta.json` records wall-clock start time so drift within a session can be inspected.
- **Fault runs are the most n = 1-sensitive (Phase 5)**: the quorum leader-kill pilot was run twice (before and after DEV-015). The failover was invisible both times, but the second run showed a ~10-s stall of publishers and consumers 22–30 s after the killed node rejoined, the first did not. The cluster runs on one laptop with 3 brokers and 4 client processes on 3 bench CPUs (`cpu_oversubscribed`), so a rejoining replica competes with the leader for CPU and disk. The slides report the recovery times of this single run and say that a repeat run did not show the late stall.

## 6. Client Ceiling, fsync and the Demo

### Harness client ceiling
- **Threat**: the Python clients reach only a fraction of what RabbitMQ can take (harness ceiling ratio 0.21 against PerfTest, `docs/evidence/crosscheck.md`); latency above that load cannot be measured with the harness, and a "no knee" result on one node means "not reached", not "none".
- **Mitigation**: saturation throughput comes from PerfTest (E1); the E2 figure marks peaks equal to the highest tested rate as lower bounds ("≥ 8,000*"); `client_limited` points are hollow and excluded from `peak_sustainable`.

### fsync inside the Docker VM
- **Threat**: Docker Desktop's virtual disk and the host's write cache may acknowledge fsync earlier than a server disk with power-loss protection; persistence and broker-crash results (E5) may therefore be optimistic. A container SIGKILL also does not lose the page cache the way a power cut would.
- **Mitigation**: stated on the threats slide; E5 is reported as "process crash", not "power loss".

### Live demo is a single illustrative run
- **Threat**: the demo shows one run; its numbers differ from run to run (two consecutive demo runs: 0.0-s and 0.5-s R1 outage).
- **Mitigation**: the demo is shown as an illustration; the slides' numbers come from the recorded experiments.
