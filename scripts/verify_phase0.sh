#!/usr/bin/env bash
set -euo pipefail

EVIDENCE_FILE="docs/evidence/phase-0.txt"
mkdir -p docs/evidence
rm -f "$EVIDENCE_FILE"

exec > >(tee -a "$EVIDENCE_FILE") 2>&1

echo "================================================================================"
echo "PHASE 0 ACCEPTANCE VERIFICATION RUNNER"
echo "Timestamp: $(date -u +'%Y-%m-%dT%H:%M:%SZ')"
echo "Host Kernel: $(uname -s -r -v -m)"
echo "Host CPUs: $(sysctl -n hw.ncpu 2>/dev/null || nproc) | Host Memory: $(sysctl -n hw.memsize 2>/dev/null || echo 0)"
echo "Docker Info: $(docker info --format 'ServerVersion={{.ServerVersion}} NCPU={{.NCPU}} MemTotal={{.MemTotal}}')"
echo "================================================================================"

echo -e "\n--- PRE-RUN CLEANUP: make down && make wipe ---"
make down || true
make wipe || true

echo -e "\n--- ITEM 1: make doctor ---"
make doctor

echo -e "\n--- ITEM 2: make verify-images ---"
make verify-images
cat docs/evidence/images.txt

echo -e "\n--- ITEM 3: make lock && make build & python check ---"
make lock
make build
make up-single
docker exec bench python --version
docker exec bench python -c "import aio_pika, pandas, pyarrow, matplotlib, docker, typer, pydantic, httpx, rich; print(aio_pika.__version__)"

echo -e "\n--- ITEM 4: make up-single container health ---"
docker ps --filter "label=com.docker.compose.project=rmqeval"

echo -e "\n--- ITEM 5: overview API JSON & Erlang version ---"
(docker exec bench curl -s -u bench:bench http://rabbit1:15672/api/overview | python3 -m json.tool | head -n 30) || true
docker exec rabbit1 rabbitmq-diagnostics erlang_version

echo -e "\n--- ITEM 6: list_feature_flags (khepri_db) ---"
docker exec rabbit1 rabbitmqctl list_feature_flags | grep khepri_db

echo -e "\n--- ITEM 7: docker inspect hostconfig (NanoCpus, Memory, RestartPolicy) ---"
docker inspect --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.RestartPolicy.Name}}' rabbit1

echo -e "\n--- ITEM 8: prometheus metrics check ---"
(docker exec bench curl -s http://rabbit1:15692/metrics | head -n 15) || true

echo -e "\n--- ITEM 9: round trip script ---"
docker exec bench python scripts/roundtrip.py

echo -e "\n--- ITEM 10: statistics interval check ---"
docker exec bench python scripts/verify_stats_interval.py

echo -e "\n--- ITEM 11: make check-clock ---"
make check-clock

echo -e "\n--- ITEM 12: fault primitives check ---"
docker exec bench python scripts/verify_fault_primitives.py

echo -e "\n--- ITEM 13: volume wipe check ---"
docker exec bench python scripts/verify_volume_wipe.py

echo -e "\n--- ITEM 14: make up-cluster & cluster_status ---"
make down
make wipe
make up-cluster
docker exec rabbit1 rabbitmqctl cluster_status
docker exec bench curl -s -u bench:bench http://rabbit1:15672/api/nodes | python3 -m json.tool

echo -e "\n--- ITEM 15: quorum on cluster ---"
docker exec bench python scripts/verify_quorum.py

echo -e "\n--- ITEM 16: cluster fault primitive ---"
docker exec bench python scripts/verify_cluster_fault.py

echo -e "\n--- ITEM 17: make up-demo (Grafana & Prometheus targets) ---"
make up-demo
# Wait for Prometheus to scrape targets
sleep 5
(docker exec bench curl -s http://prometheus:9090/api/v1/targets | python3 -m json.tool | head -n 40) || true
docker exec bench curl -s http://grafana:3000/api/health

echo -e "\n--- ITEM 18: Marp image run check ---"
# shellcheck disable=SC1091
source docker/versions.env
docker run --rm "$MARP_IMAGE" --version

echo -e "\n--- UNIT TEST SMOKE: make test ---"
make test

echo -e "\n================================================================================"
echo "ALL PHASE 0 ACCEPTANCE CHECKS PASSED SUCCESSFULLY."
echo "Evidence recorded to: $EVIDENCE_FILE"
echo "================================================================================"
