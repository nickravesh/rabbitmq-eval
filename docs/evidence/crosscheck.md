# PerfTest cross-check (§7.3)

Generated 2026-11-22 22:31 UTC by `rmqbench crosscheck` from `results/processed/runs.csv`.

Settings (both tools): single node, fresh broker per run, 1 producer / 1 consumer, 1 KB, persistent, publisher confirms with a 500-message window, prefetch 100, manual ack, 2000 msg/s offered, 60 s. PerfTest receive rate = mean of its per-second `received` values for seconds >= 15 (§5.1); PerfTest median latency = median of its per-second consumer-latency medians over the same seconds. Harness = `consumed_mean` and per-run `p50` over the 60-s window after a 15-s warm-up. Values are medians over valid repetitions (range in brackets).

| Case | Queue | Harness consumed msg/s | PerfTest recv msg/s | Deviation | <= 5 % | Harness p50 ms | PerfTest p50 ms | abs diff ms | tolerance ms | p50 OK | Result |
|---|---|---|---|---|---|---|---|---|---|---|---|
| CC1 | classic | 2000.0 (2000.0-2000.0) | 2001.0 (2000.9-2001.1) | 0.05% | yes | 0.346 (0.345-0.369) | 0.151 | 0.195 | 1.000 | yes | **PASS** |
| CC2 | quorum | 2000.0 (2000.0-2000.0) | 2001.0 (2000.9-2001.1) | 0.05% | yes | 0.572 (0.541-0.572) | 0.283 | 0.289 | 1.000 | yes | **PASS** |

Valid reps: CC1 harness 3, PerfTest 3; CC2 harness 3, PerfTest 3
Harness flags seen: CC1: none; CC2: none

**Blocking criteria: PASS**

## Harness ceiling ratio (informational)

- calibrated `max_clean_rate_per_producer`: 8000 msg/s
- harness 1P/1C consumed at that rate (median, calibration runs): 8000.0 msg/s
- PerfTest 1P/1C unthrottled `recv_rate` (classic, transient, median of 3 reps): 37987.0 msg/s
- **harness ceiling ratio = 0.21** (< 0.5: the E2 slide must state that latency above the harness ceiling was not measured and that E1/PerfTest supplies saturation throughput)
