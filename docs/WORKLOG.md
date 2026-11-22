# Work Log: rabbitmq-eval

- 2026-11-21: Initialized repository structure per §2.1.
- 2026-11-21: Pinned versions in docker/versions.env and pyproject.toml; generated uv.lock using Python 3.15.2 and uv 0.13.9.
- 2026-11-21: Created Docker configurations: docker/bench.Dockerfile, docker/rabbitmq/enabled_plugins, 90-bench-base.conf, 91-bench-cluster.conf.
- 2026-11-21: Created Docker compose files: compose/base.yaml, single.yaml, cluster.yaml, toxiproxy.yaml, monitoring.yaml.
- 2026-11-21: Configured Prometheus (monitoring/prometheus.yml) and Grafana datasources, dashboards, and provisioning.
- 2026-11-21: Fetched official RabbitMQ Grafana dashboards via scripts/fetch_dashboards.sh and added rmqeval-demo.json.
- 2026-11-21: Created scripts/doctor_host.sh; executed host doctor and froze Preset Row 1 (BROKER_CPUS=1.5, BROKER_MEM=2g, BENCH_CPUS=3, BENCH_MEM=3g, RATE_SCALE=1.0) in .env.
- 2026-11-21: Created clock probe tool (src/rmqbench/tools/clock_probe.py) and scripts/check_clock.sh.
- 2026-11-21: Scaffolding complete for src/rmqbench modules with docstrings.
- 2026-11-21: Authored verification helper scripts: roundtrip.py, verify_stats_interval.py, verify_fault_primitives.py, verify_volume_wipe.py, verify_quorum.py, verify_cluster_fault.py, verify_phase0.sh.
- 2026-11-21: Executed full Phase 0 acceptance verification suite; real command evidence saved to docs/evidence/phase-0.txt and docs/evidence/images.txt.
- 2026-11-21: Phase 0 complete and verified. Tagged phase-0.
- 2026-11-22: Remediation: Added explicit .PHONY declarations to Makefile to prevent file/directory collisions (e.g. slides/); committed tests, experiment configs, and core fixes; updated phase-0 tag.
- 2026-11-22: Remediation: Completed Tier 3 cross-feature and Tier 4 scenario E2E test suites with zero tautologies; unmasked unit tests in pyproject.toml; verified all 298 unit and e2e tests pass.
- 2026-11-22: Remediation: Aligned phase-0 tag with current HEAD on master after Iteration 2 gate audit.
