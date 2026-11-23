#!/usr/bin/env bash
# Overnight batch runner (§8 Phases 4-6, §4.5 #9). Resumable: re-run the same command to continue.
#
#   scripts/overnight.sh A        # single-node E1, E2, E3 core specs (Batch A)
#   scripts/overnight.sh B        # single-node fault specs: E5/F1, E7/F6 (Batch B; F7 runs in Batch A as part of E3)
#   scripts/overnight.sh C        # cluster3: E1, E2, E6/F3+F5 (Batch C)
#   scripts/overnight.sh all      # A, B, C in order (switches topology between B and C)
#
# Runs under `caffeinate -dimsu` so the Mac does not sleep; output goes to results/logs/.
# Never re-runs failed runs: diagnose them first (§7.7), then use
#   make run EXP="--retry-failed --note '<diagnosis>' <spec>"
set -euo pipefail
cd "$(dirname "$0")/.."

BATCH="${1:-}"
A_SPECS=(experiments/e1_peak_throughput_single.yaml experiments/e2_latency_vs_load_single.yaml
         experiments/e3_burst_overload_single.yaml experiments/e3_concurrency_single.yaml
         experiments/e3_disk_alarm_single.yaml)
B_SPECS=(experiments/e5_broker_crash_single.yaml experiments/e7_consumer_crash_single.yaml)
C_SPECS=(experiments/e1_peak_throughput_cluster3.yaml experiments/e2_latency_vs_load_cluster3.yaml
         experiments/e6_leader_kill_cluster3.yaml experiments/e6_quorum_loss_cluster3.yaml)

mkdir -p results/logs
LOG="results/logs/batch-${BATCH:-none}-$(date -u +%Y%m%dT%H%M%SZ).log"

topology() {  # make sure the requested topology is up; a switch needs down + wipe (WORKLOG 2026-11-22)
  local want="$1" running
  running=$(docker ps --format '{{.Names}}' | grep -c '^rabbit[23]$' || true)
  if [[ "$want" == single && "$running" -gt 0 ]] || [[ "$want" == cluster3 && "$running" -eq 0 ]]; then
    make down && make wipe
    if [[ "$want" == single ]]; then make up-single; else make up-cluster; fi
  fi
}

run_specs() {
  local missing=()
  for s in "$@"; do [[ -f "$s" ]] || missing+=("$s"); done
  if (( ${#missing[@]} )); then echo "missing specs (not written yet): ${missing[*]}" >&2; exit 2; fi
  make check-clock
  make run EXP="$*"
  make analyze
}

batch() {
  case "$1" in
    A) topology single; run_specs "${A_SPECS[@]}" ;;
    B) topology single; run_specs "${B_SPECS[@]}" ;;
    C) topology cluster3; run_specs "${C_SPECS[@]}" ;;
    *) echo "usage: $0 A|B|C|all" >&2; exit 2 ;;
  esac
}

main() {
  echo "batch $BATCH started $(date -u +%Y-%m-%dT%H:%M:%SZ) at $(git rev-parse --short HEAD)"
  if [[ -n "$(git status --porcelain)" ]]; then
    echo "WARNING: working tree is dirty; meta.json will record git_dirty=true" >&2
  fi
  if [[ "$BATCH" == all ]]; then batch A; batch B; batch C; else batch "$BATCH"; fi
  echo "batch $BATCH finished $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}

if [[ "${CAFFEINATED:-}" != 1 ]]; then
  if command -v caffeinate >/dev/null; then
    caffeinate -dimsu env CAFFEINATED=1 bash "$0" "$@" 2>&1 | tee "$LOG"
  else
    CAFFEINATED=1 bash "$0" "$@" 2>&1 | tee "$LOG"
  fi
  exit "${PIPESTATUS[0]}"
fi
main
