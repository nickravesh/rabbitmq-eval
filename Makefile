SHELL := /bin/bash
include docker/versions.env
export

BASE    = docker compose --project-directory . -p rmqeval --env-file docker/versions.env --env-file .env
SINGLE  = $(BASE) -f compose/base.yaml -f compose/single.yaml
CLUSTER = $(BASE) -f compose/base.yaml -f compose/cluster.yaml
# The bench container has no git: pass the commit/dirty state in for meta.json (§4.6).
GIT_COMMIT      := $(shell git rev-parse HEAD 2>/dev/null)
GIT_DIRTY       := $(shell git status --porcelain 2>/dev/null | grep -q . && echo 1 || echo 0)
COMPOSE_VERSION := $(shell docker compose version --short 2>/dev/null)
BENCH   = docker exec -e RMQ_GIT_COMMIT=$(GIT_COMMIT) -e RMQ_GIT_DIRTY=$(GIT_DIRTY) -e RMQ_COMPOSE_VERSION=$(COMPOSE_VERSION) bench
HOSTINFO = bash scripts/host_info.sh results/host_info.json
EXP    ?=

.PHONY: init doctor verify-images lock build up-single up-cluster up-single-net up-demo down shell test smoke smoke-cluster check-clock calibrate crosscheck run analyze figures slides demo demo-replay all-experiments archive-raw reproduce-quick reproduce wipe pilot-single pilot-faults pilot-cluster pilot-analyze

init:
	cp -n .env.example .env || true

doctor:
	bash scripts/doctor_host.sh

verify-images:
	@mkdir -p docs/evidence
	bash -c 'for i in $(RABBITMQ_IMAGE) $(PERFTEST_IMAGE) $(TOXIPROXY_IMAGE) $(PROMETHEUS_IMAGE) $(GRAFANA_IMAGE) $(MARP_IMAGE) $(PYTHON_IMAGE); do docker pull $$i || exit 1; docker image inspect --format "$$i {{index .RepoDigests 0}}" $$i; done' | tee docs/evidence/images.txt

lock:
	docker run --rm -v "$$PWD":/w -w /w $(PYTHON_IMAGE) sh -c "pip install -q uv==$(UV_VERSION) && uv lock"

build:
	RMQ_TOPOLOGY=single $(SINGLE) build bench

up-single:
	RMQ_TOPOLOGY=single $(SINGLE) up -d --build --remove-orphans --wait

up-cluster:
	RMQ_TOPOLOGY=cluster3 $(CLUSTER) up -d --build --remove-orphans --wait

up-single-net:
	RMQ_TOPOLOGY=single $(SINGLE) -f compose/toxiproxy.yaml up -d --build --remove-orphans --wait

up-demo:
	RMQ_TOPOLOGY=cluster3 $(CLUSTER) -f compose/monitoring.yaml up -d --build --remove-orphans --wait

down:
	RMQ_TOPOLOGY=cluster3 $(CLUSTER) -f compose/toxiproxy.yaml -f compose/monitoring.yaml down --remove-orphans

wipe:
	docker volume rm -f rmqeval_rabbit1_data rmqeval_rabbit2_data rmqeval_rabbit3_data 2>/dev/null || true

shell:
	docker exec -it bench bash

test:
	$(BENCH) pytest -q -m "not integration"

smoke:
	$(HOSTINFO)
	$(BENCH) rmqbench run experiments/smoke_single.yaml && $(BENCH) pytest -q -m integration tests/integration/test_smoke_single.py

smoke-cluster:
	$(HOSTINFO)
	$(BENCH) rmqbench run experiments/smoke_cluster3.yaml && $(BENCH) pytest -q -m integration tests/integration/test_smoke_cluster.py

check-clock:
	bash scripts/check_clock.sh

calibrate:
	$(HOSTINFO)
	$(BENCH) rmqbench calibrate

run:
	$(HOSTINFO)
	$(BENCH) rmqbench run $(EXP)

crosscheck:
	$(HOSTINFO)
	$(BENCH) rmqbench run experiments/crosscheck_perftest_single.yaml experiments/crosscheck_harness_single.yaml experiments/crosscheck_ceiling_perftest_single.yaml
	$(BENCH) rmqbench analyze
	$(BENCH) rmqbench crosscheck

analyze:
	$(BENCH) rmqbench analyze
	$(BENCH) rmqbench key-numbers --processed results/processed

figures:
	$(BENCH) rmqbench figures

# Deck numbers come from key_numbers.json of the results of record (DEV-012); KEYS= to use another table set.
KEYS ?= results/pilot/processed/key_numbers.json
FIGS ?= ../results/pilot/figures
slides:
	$(BENCH) rmqbench render-deck --key-numbers $(KEYS) --figures $(FIGS)
	docker run --rm -v "$$PWD":/home/marp/app $(MARP_IMAGE) slides/deck.md --theme-set slides/theme.css -o slides/deck.pdf --allow-local-files
	docker run --rm -v "$$PWD":/home/marp/app $(MARP_IMAGE) slides/deck.md --theme-set slides/theme.css -o slides/deck.html --allow-local-files

# -it only with a terminal; without one the fault fires on schedule (pre_fault_s) instead of on ENTER.
TTY = `test -t 0 && echo -it`
demo:
	docker exec $(TTY) -e RMQ_GIT_COMMIT=$(GIT_COMMIT) -e RMQ_GIT_DIRTY=$(GIT_DIRTY) bench rmqbench demo experiments/demo_failover_cluster3.yaml

# Fallback tier 1: needs only the bench container (brokers may be stopped).
demo-replay:
	docker exec $(TTY) bench rmqbench demo-replay results/demo/latest

BATCH ?= all
all-experiments:
	bash scripts/overnight.sh $(BATCH)

RAW ?= results/raw
archive-raw:
	bash scripts/archive_raw.sh $(RAW)

# A topology switch needs down + wipe (a single node never boots on a cluster volume, WORKLOG 2026-11-22).
# (Separate $(MAKE) calls: make runs a goal only once per invocation, so a repeated `down wipe` would be skipped.)
reproduce-quick:
	$(MAKE) init build
	$(MAKE) down wipe up-single smoke
	$(MAKE) down wipe up-cluster smoke-cluster
	$(MAKE) analyze figures

# Full scientific reproduction (spec repetitions, ~10+ h): results/raw -> results/processed, figures, deck.
reproduce:
	$(MAKE) reproduce-quick
	$(MAKE) down wipe up-single calibrate
	$(MAKE) all-experiments
	$(MAKE) analyze figures
	$(MAKE) slides KEYS=results/processed/key_numbers.json FIGS=../results/figures

# Phase 4/5 pilots: 1 rep per configuration into a separate tree (never mixed into results/raw).
PILOT_SINGLE = experiments/e1_peak_throughput_single.yaml experiments/e2_latency_vs_load_single.yaml experiments/e3_burst_overload_single.yaml experiments/e3_concurrency_single.yaml experiments/e3_disk_alarm_single.yaml
PILOT_FAULTS  = experiments/e5_broker_crash_single.yaml experiments/e7_consumer_crash_single.yaml
PILOT_CLUSTER = experiments/e1_peak_throughput_cluster3.yaml experiments/e2_latency_vs_load_cluster3.yaml experiments/e6_leader_kill_cluster3.yaml experiments/e6_quorum_loss_cluster3.yaml

# One-rep pilots = the data of record for the slides (DEV-012). They write results/pilot/*, never results/raw.
pilot-single:
	$(HOSTINFO)
	$(BENCH) rmqbench run --reps 1 --results-dir results/pilot/raw $(PILOT_SINGLE)
	$(MAKE) pilot-analyze

# Single-node fault pilots (E5/F1, E7/F6); needs the single topology (make up-single).
pilot-faults:
	$(HOSTINFO)
	$(BENCH) rmqbench run --reps 1 --results-dir results/pilot/raw $(PILOT_FAULTS)
	$(MAKE) pilot-analyze

# Cluster pilots (E1, E2 cluster3, E6/F3+F5); needs the cluster (make down wipe up-cluster).
pilot-cluster:
	$(HOSTINFO)
	$(BENCH) rmqbench run --reps 1 --results-dir results/pilot/raw $(PILOT_CLUSTER)
	$(MAKE) pilot-analyze

pilot-analyze:
	$(BENCH) rmqbench analyze --raw results/pilot/raw --out results/pilot/processed
	$(BENCH) rmqbench figures --processed results/pilot/processed --out results/pilot/figures
	$(BENCH) rmqbench key-numbers --processed results/pilot/processed
	$(BENCH) rmqbench numbers-md --key-numbers results/pilot/processed/key_numbers.json --out slides/numbers.md
