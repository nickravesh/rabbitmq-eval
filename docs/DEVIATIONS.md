# Deviations from implementation-plan.md

## DEV-001: Standard Tab Indentation in Makefile
- **Plan Section**: §3.5 Makefile specifies `.RECIPEPREFIX := >`.
- **Departure**: Standard ASCII tab characters (`\t`) used for recipes instead of `>`.
- **Rationale**: Host environment uses Apple macOS default GNU Make 3.81. The `.RECIPEPREFIX` variable was only introduced in GNU Make 3.82 and causes syntax errors (`missing separator`) under Make 3.81. Using standard tabs preserves full compatibility across all Unix systems while executing the exact recipes specified in the plan.

## DEV-002: Inclusion of `curl` and `procps` in `docker/bench.Dockerfile`
- **Plan Section**: §3.2 and §3.6 items 5, 8 specify querying RabbitMQ management API and metrics endpoints from inside the bench container via `curl`.
- **Departure**: Installed `curl` and `procps` via Debian package manager in `docker/bench.Dockerfile`.
- **Rationale**: The official Debian trixie slim image (`python:3.15.2-slim-trixie`) does not include `curl` in its base layer. Installing `curl` ensures that all Phase 0 acceptance verification commands execute reliably.

## DEV-003: RabbitMQ Quorum Queue Dashboard Upstream Name
- **Plan Section**: §3.3 fetch_dashboards.sh downloads the 3 official RabbitMQ dashboards.
- **Departure**: Upstream v4.4.1 naming for quorum queue dashboard is `RabbitMQ-Quorum-Queues-Raft.json` (saved as `RabbitMQ-Quorum-Queues.json`).
- **Rationale**: In RabbitMQ 4.4.1, the upstream repository named the quorum queue dashboard `RabbitMQ-Quorum-Queues-Raft.json`. Downloading from this exact URL ensures the official dashboard is fetched without 404 errors.

## DEV-004: Git commit and host facts passed into the bench container
- **Plan Section**: §4.6 `meta.software.git_commit/git_dirty`, `meta.host.*`.
- **Departure**: The bench container has no `git` and cannot see macOS. The Makefile passes `RMQ_GIT_COMMIT`, `RMQ_GIT_DIRTY` and `RMQ_COMPOSE_VERSION` to every `docker exec bench …`, and `scripts/host_info.sh` writes `results/host_info.json` (model, chip, CPUs, RAM, macOS, AC power) before `smoke`, `smoke-cluster`, `calibrate` and `run`. `meta.json` copies both. Values that cannot be determined are stored as `null`, never as placeholders.
- **Rationale**: Before this change every `meta.json` had `git_commit: "unknown"` (so §7.6 code-freeze checks were impossible) and a hard-coded 16 GiB host RAM.

## DEV-005: Interpretation of two §5.5 / §5.2 corner cases
- **R2 sentinel (§5.5)**: taken literally, the pair (last delivery, `t_drain`) always exceeds `G_c` because the drain rule waits ≥ 3 s without deliveries, so every fault run would report `consume_never_resumed`. A consume stall is counted only if it starts more than `G_c` before `t_stop` (consumption stopped while producers were still running). Test C1–C6 expectations are unchanged.
- **Latency window of fault runs (§5.2)**: fault runs have no `W`; their per-run latency percentiles use `[t0 + warmup_s, t_stop)` (the whole post-warm-up production period). The same period is used for the `client_limited`/`bench_cpu_saturated` window of §5.6 ("whole production period" = `[t0, t_stop)`).
- **`t_stop`**: stored as the scheduled producers-stop instant (`meta.timing.marks_ns.producers_stop`), not the moment producer processes finished awaiting pending confirms.

## DEV-006: Container stats streamed, management API polled on a fixed grid
- **Plan Section**: §2.6 `collect/sampler.py`, D23 (1 Hz).
- **Departure**: `docker stats` is read via one streaming reader per container (`stats(stream=True)`, ≈1 Hz) instead of a blocking call inside the 1 Hz loop; queue/node samples are taken on a drift-free 1-s grid. The `bench` container is sampled too (needed for `bench_cpu_saturated`).
- **Rationale**: the blocking call took ~1–2 s per container, so the old sampler ran at ~0.4 Hz (2–3 s gaps), violating D23.

## DEV-007: PerfTest output source and fixture
- **Plan Section**: §2.6 `perftest.py`, §7.1 PT1, §9 #20.
- **Departure**: The previously committed `tests/fixtures/perftest_2.26.0_sample.txt` was not a real capture (its line format — `time: 1.000s … latency: … us` — does not exist in 2.26.0). It was replaced on 2026-11-22 by a real 20-s capture of the pinned image plus the `-o/--output-file` CSV of the same run (`perftest_2.26.0_sample.csv`). The runner uses `-o` (preferred by the plan) and copies the file out of the PerfTest container with `get_archive`; the console parser is the fallback. Columns that 2.26.0 prints beyond §6.1 (max latency, confirm rate/latency) are kept as extra columns; none of the §6.1 columns is missing.
- **Note**: PerfTest's own summary line (`receiving rate avg: 2087 msg/s` in the capture) differs from the mean of its per-second rows (≈ 2001 msg/s). §5.1's definition (mean of per-second `received` for seconds ≥ 15) is used; PT1 checks both parsers against the real values.

## DEV-008: Calibration — "highest clean step" read as the highest step with all lower steps clean
- **Plan Section**: §7.5 step 2.
- **Departure**: `max_clean_rate_per_producer` is the highest rate step such that it and every lower step have no rep with `client_limited` or `bench_cpu_saturated` (and no failed rep). A literal "highest step at which no rep is flagged" could skip over a flagged step because of noise. Per-step details are in `results/calibration.json`.

## DEV-009: PerfTest receive rate weighted by reporting interval
- **Plan Section**: §5.1 ("PerfTest runs: mean `recv_rate` over seconds ≥ 15 of its output").
- **Departure**: each per-second row is weighted by the time since the previous row. Identical to the plain mean when PerfTest prints every second; correct when its reporter skips seconds under overload (seen in the E1 pilot, quorum 128 KB: 11 of 60 window rows missing). `runs.csv` gains `perftest_coverage` (printed rows ÷ window seconds) so such runs are visible.

## DEV-010: 1-Hz queue depth — Prometheus counters and `quorum_tick_interval = 1000`
- **Plan Section**: D23, §2.6 `collect/sampler.py`, §5.4 drain, §5.5 R4.
- **Finding (Phase 4 pilot, 2026-11-23)**: with `collect_statistics_interval = 1000` the management API's `/api/queues/<q>` still changed only every 5 s (the management agent keeps queue samples at 5-s resolution, `sample_retention_policies basic {605,5}`), and quorum queues emit their counters only every `quorum_tick_interval` = 5000 ms. Verified live: management 9993 → 20003 → 30013 every 5 s; Prometheus per-second for classic; quorum per-second only after setting the tick to 1000.
- **Departure**: queue depth (sampler and drain check) now comes from the queue leader's Prometheus endpoint (`/metrics/detailed?family=queue_coarse_metrics`); the management API is still used to find the leader and the consumer count. `docker/rabbitmq/advanced.config` sets `{rabbit, [{quorum_tick_interval, 1000}]}` on every node (approved by the user 2026-11-23). Its SHA-256 is in `meta.broker.conf_sha256`.

## DEV-011: Broker memory sized to the container (`total_memory_available_override_value = 2GB`)
- **Plan Section**: §3.3 broker config (`vm_memory_high_watermark.relative = 0.4`), §3.4 resource preset (`BROKER_MEM=2g`).
- **Finding**: RabbitMQ computed its total memory from the Docker VM (7.9 GB) instead of the 2 GiB container limit: watermark 3174 MiB > cap, so memory pressure would end in an OOM kill instead of the memory alarm/flow control (E1 pilot quorum 128 KB reached 1.26 GiB).
- **Departure**: `total_memory_available_override_value = 2GB` in `90-bench-base.conf` (watermark now 763 MiB). Must stay equal to `BROKER_MEM`. Approved by the user 2026-11-23.

## DEV-012: Results of record come from one-repetition pilots (`results/pilot/`); full batches stay available
- **Plan Section**: §4.4 (reps 3–5), D14, §4.7 time budget, §8 Phases 4–6.
- **Decision (user, 2026-11-23)**: the numbers and figures used for the slides come from one-repetition pilot runs of every configuration, kept in `results/pilot/{raw,processed,figures}` (`make pilot-single`, and the Phase 5 pilot targets). The full scientific batches are left intact and unexecuted: `make all-experiments BATCH=A|B|C` (or `scripts/overnight.sh`) runs every spec with the repetitions written in the spec files into `results/raw/`, and `make analyze figures` builds the full-repetition tables and figures in `results/processed/` and `results/figures/`. The two trees never mix.
- **Reason**: the host is a fanless MacBook Air (M4); ~10 h of sustained load would throttle the SoC and bias later runs, and the work is a class project.
- **Consequences, stated on the slides**: n = 1 per configuration — no spread/error bars (median/min/max degenerate to the single value); single runs are sensitive to transient noise, most of all recovery times in fault runs; configuration order is still randomized within the single repetition. The pilot runs used as results of record are those produced on code that is unchanged in its measurement path (`workload/`, `orchestrator.py`, `environment.py`, `collect/`, broker config) since commit 8366601; earlier pilot data are archived in `results/pilot/_archive_run1/`.
  Phase 5 (commit b46c306) touched `workload/` and `orchestrator.py` only in ways that cannot change a single-node run without `start_consumer`: the client node list is no longer rotated per worker (a single-node list has one element), and `start_consumer` clears the crash request. The Phase 4 single-node pilots therefore remain the results of record.

## DEV-013: R3 dip bins must end by `t_stop`
- **Plan Section**: §5.5 R3 ("the first bin `≥ floor(t_f_rel)` with `consumed[d] < 0.9 × B` and `d < t_stop_rel`").
- **Finding (F6 test run, 2026-11-23)**: `t_stop` is never on a bin edge (it was 0.35 ms after one). The bin that starts just before `t_stop` is almost empty because production ended, so the literal `d < t_stop_rel` reported a dip — and then `never_recovered` — in a run whose consumed rate never left 998–1002 msg/s.
- **Departure**: a dip bin must lie fully inside the production period (`d + 1 ≤ t_stop_rel`), the same condition §5.5 already imposes on the recovery bins `k … k+4`. Test `test_C2b_partial_bin_at_stop_is_not_a_dip`.

## DEV-014: R1 (client-visible outage) does not apply to confirms-off runs
- **Plan Section**: §5.5 R1 (defined on `t_confirm` of `ACKED` rows), §4.3 F1 grid (confirms on/off).
- **Finding (E5 pilot, 2026-11-23)**: with confirms off there are no confirm times, so the literal rule found the sentinel gap and reported `never_resumed = true` for runs whose publishers resumed 22 s after the crash.
- **Departure**: when a run has no `ACKED` rows and some `UNCONFIRMED` rows, R1 is skipped: `outage_*`, `never_resumed` and `fault_invisible` are null and `r1_applicable = false` (new `runs.csv` column). The fault is still described by `client_reconnect_s` and R2–R4; figures print "n/a (no confirms)". Test `test_C2c_confirms_off_r1_not_applicable`.

## DEV-015: Consumers re-subscribe after a broker `basic.cancel`; two new events
- **Plan Section**: §2.4 consumer flow, §2.6 `workload/consumer.py` and closed event list, §4.3 F3.
- **Finding (E6 pilot, classic leader kill, 2026-11-23)**: when the node hosting a classic queue dies, RabbitMQ cancels that queue's consumers (`basic.cancel`) while their own connections — to rabbit2 — stay up. The harness re-subscribed only after a reconnect, so after rabbit3 returned the queue held 57 632 messages with 0 consumers and the drain timed out. A real client must handle the cancel notification; the harness bug would have been reported as "classic queue never recovers".
- **Departure**: the consumer registers a consumer-cancel callback; on a broker cancel it logs `consumer_cancelled`, then re-opens a channel and re-subscribes every 0.25 s until it succeeds (`consumer_resubscribed` with the attempt count). Both names are added to the closed event set. Runs of `e6_*` made before this change are archived in `results/pilot/_archive_e6_pre_dev015/`.
- **Also**: two e2e tests (`test_broker_environment_declare_classic_queue`, `test_bva_topology_declare_100_queues`) declared queues on the live broker during `make test`; they now use the pure `build_topology`, so `make test` is safe while an experiment runs.

## DEV-016: Demo dashboard inputs, slide-number pipeline, deck paths
- **Plan Section**: §6.5 (numbers.md), §6.7 (dashboard reads `worker_stats`), §8 Phase 6/7.
- **Departures**:
  1. `worker_stats` gains three consumer-only columns at the end — `redelivered` (cumulative) and `lat_p50_ms` / `lat_p99_ms` (nearest-rank over the deliveries of the 1-s interval) — so the dashboard shows latency without reading the delivery logs. Analysis does not use them. Runs made before commit c41df79 (all pilot runs of record) lack them; nothing else in the measurement path changed.
  2. The dashboard's live counters lag the producers by up to one stats interval; at the end it shows the §5.3 counts computed from the message logs (`demo_summary.json`). Its outage timer works on 1-s rates, so a sub-second confirm gap (the demo's 0.5-s R1 outage) shows as "no outage" while the §5.5 result block reports it.
  3. The deck is a template (`slides/deck.template.md`) with `{{key}}` placeholders filled from `key_numbers.json` by `rmqbench render-deck`; an unknown key fails the build. `make slides` uses the pilot key numbers and figures (DEV-012); `make reproduce` renders it from `results/processed` and `results/figures`.
  4. Under DEV-012, `key_numbers.json` and the data freeze (tag `data-freeze`, `results/pilot/raw_manifest.json`) are made from the pilot tree; `make analyze` also writes `results/processed/key_numbers.json` for the full batches.
  5. `fault.trigger: manual` is implemented in the orchestrator (`RunOrchestrator.fault_trigger`); `make demo` without a terminal fires the fault on schedule (used for the recorded runs).
