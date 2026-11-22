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
