#!/usr/bin/env bash
# Collects the Phase 3 acceptance evidence (§8 Phase 3, §7.4) into docs/evidence/phase-3.txt.
# Every section is the verbatim output of the command shown in its header.
set -u
OUT=docs/evidence/phase-3.txt
BENCH=(docker exec -e "RMQ_GIT_COMMIT=$(git rev-parse HEAD)" -e "RMQ_GIT_DIRTY=$(git status --porcelain | grep -q . && echo 1 || echo 0)" bench)
mkdir -p docs/evidence
section() { printf '\n==================== %s ====================\n$ %s\n' "$1" "$2" >> "$OUT"; }
run() { local title="$1"; shift; section "$title" "$*"; "$@" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }

{
  echo "Phase 3 evidence - Metrics, analysis, PerfTest, calibration"
  echo "generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git HEAD:  $(git rev-parse HEAD)  dirty=$(git status --porcelain | grep -q . && echo yes || echo no)"
} > "$OUT"

run "1. git log" git log --oneline -6
run "2. make test (unit + e2e, includes all §7.1 tests)" "${BENCH[@]}" pytest -q -m "not integration" -p no:cacheprovider
run "3. §7.1 test ids (L, A, T, R, C, FL, PT)" "${BENCH[@]}" pytest -q -p no:cacheprovider --collect-only -q tests/unit/test_latency.py tests/unit/test_aggregate.py tests/unit/test_throughput.py tests/unit/test_reliability.py tests/unit/test_recovery.py tests/unit/test_flags.py tests/unit/test_perftest_parser.py
run "4. rmqbench analyze (smoke, calibration and cross-check runs)" "${BENCH[@]}" rmqbench analyze
run "5. processed tables" ls -l results/processed
run "6. runs.csv (selected columns)" "${BENCH[@]}" python -c "import pandas as pd; r=pd.read_csv('results/processed/runs.csv'); pd.set_option('display.width',250); pd.set_option('display.max_rows',200); print(r[['run_id','status','valid','flags','consumed_mean','p50_ms','p99_ms','sent','lost','duplicates','drain_status','outage_s','t_recovered_s','recv_rate_mean']].to_string())"
run "7. configs.csv (calibration)" "${BENCH[@]}" python -c "import pandas as pd; c=pd.read_csv('results/processed/configs.csv'); pd.set_option('display.width',250); print(c[c.experiment=='calibrate_single'][['label','n_reps','n_valid','n_hollow','consumed_mean_median','p50_ms_median','p99_ms_median','p99_ms_min','p99_ms_max','bench_cpu_pct_mean_median','sustainable_config']].sort_values('label').to_string())"
run "8. analysis_manifest.json" cat results/processed/analysis_manifest.json
run "9. results/calibration.json" cat results/calibration.json
run "10. rmqbench figures (E2 prototype drawn from calibration data)" "${BENCH[@]}" rmqbench figures --only fig_e2_latency_vs_load --experiments calibrate_single
run "11. figure files" ls -l results/figures
run "12. docs/evidence/crosscheck.md" cat docs/evidence/crosscheck.md
run "13. validate-spec" "${BENCH[@]}" rmqbench validate-spec experiments/smoke_single.yaml experiments/smoke_cluster3.yaml experiments/calibrate_single.yaml experiments/crosscheck_perftest_single.yaml experiments/crosscheck_harness_single.yaml experiments/crosscheck_ceiling_perftest_single.yaml
echo "evidence written to $OUT"
