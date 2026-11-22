# Run Failure and Triage Playbook

This playbook outlines mandatory diagnostic procedures and troubleshooting steps when a benchmark run fails, aborts, or produces anomalous metrics.

## Diagnostic Ground Rules (§7.7)

1. **Diagnose Before Re-running**:
   Inspect run-specific artifacts before attempting any re-run:
   - `events-*.jsonl`: Event chronology and state transitions.
   - `broker-<node>.log`: Erlang/RabbitMQ broker logs (last 2000 lines).
   - `worker_stats-*.csv`: Internal worker telemetry (CPU %, event loop lag, pacer lag).
   - `node_samples.csv` & `queue_samples.csv`: 1 Hz management telemetry.
   Record diagnostic findings in `docs/WORKLOG.md`.

2. **Never Delete Failed Runs**:
   Failed or invalid run directories must be preserved. If retried via `--retry-failed`, the original directory is archived as `*.failed-<n>`.

3. **Retries Require Explicit Written Notes**:
   Command invocation `rmqbench run --retry-failed` strictly requires `--note "<diagnosis>"`. The rationale is appended to `results/raw/<exp>/retry_notes.jsonl`.

4. **Definition Immobility**:
   Never adjust thresholds, time windows, or metric definitions to force a failing test to pass. Any definition change requires an entry in `docs/DEVIATIONS.md` and complete re-analysis of all historical runs.

5. **Three Strikes Rule**:
   If an identical failure occurs 3 consecutive times, abort the batch. Document root-cause evidence in `docs/WORKLOG.md` and resolve the bug before resuming.

## Symptom Triage Matrix

| Symptom | Diagnostic Checks | Likely Cause & Action |
|---|---|---|
| **Message loss ($>0$) with confirms on** | Check `producer-*.parquet` sequence contiguity, `unexpected` count in `delivery-*.parquet`, `drain_status`, broker log alarms. | If confirmed messages are missing post-drain, verify whether consumer stopped prematurely or harness drained before in-flight tasks resolved. Reproduce with `smoke_single.yaml` at 500 msg/s. If reproducible under clean accounting, document as an empirical broker finding. |
| **Negative or near-zero latency** | Run `make check-clock`. Verify all containers share identical kernel clock. Check $t_{\text{send}}$ timestamp placement. | Clock base divergence between host and container, or premature timestamp assignment. Invalidate affected runs and fix timestamp order. |
| **Plateau throughput identical across queue types** | Inspect `client_limited` and `bench_cpu_saturated` flags in `runs.csv`. Inspect worker CPU in `worker_stats`. Compare against `PerfTest`. | Python client process CPU saturation. Scale worker processes (`producers`/`consumers`) or lower pacing rate to remain within clean client capacity ($\le 70\%$ of calibration ceiling). |
| **Run hangs during drain phase** | Check `queue_samples.csv` for unacknowledged messages. Check consumer health in `worker_stats`. Check prefetch count and consumer `processing_ms`. | Consumer deadlock, unhandled exception, or missing drain signal. If purely processing backlog, increase `drain_timeout_s` in experiment spec and record in `docs/DEVIATIONS.md`. |
| **Broker container restart violation** | Inspect `docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' rabbit1`. | Restart policy set to anything other than `no`. Ensure compose files specify `restart: "no"`. |
