#!/usr/bin/env bash
# Phase 4 acceptance evidence (§8 Phase 4, §7.4) -> docs/evidence/phase-4.txt. Verbatim command output.
set -u
OUT=docs/evidence/phase-4.txt
BENCH=(docker exec -e "RMQ_GIT_COMMIT=$(git rev-parse HEAD)" -e "RMQ_GIT_DIRTY=$(git status --porcelain | grep -q . && echo 1 || echo 0)" bench)
P=results/pilot/processed
section() { printf '\n==================== %s ====================\n$ %s\n' "$1" "$2" >> "$OUT"; }
run() { local title="$1"; shift; section "$title" "$*"; "$@" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }
py() { local title="$1" code="$2"; section "$title" "python: $code"; "${BENCH[@]}" python -c "import pandas as pd; pd.set_option('display.width',250); pd.set_option('display.max_rows',200); $code" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }

{
  echo "Phase 4 evidence - Workload experiments E1-E3 (specs, single-node pilots, figures)"
  echo "generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git HEAD:  $(git rev-parse HEAD)  dirty=$(git status --porcelain | grep -q . && echo yes || echo no)"
} > "$OUT"

run "1. git log" git log --oneline -8
run "2. make test" "${BENCH[@]}" pytest -q -m "not integration" -p no:cacheprovider
run "3. smoke gate after DEV-010/011 (results/logs/smoke-2026-11-23.log)" tail -4 results/logs/smoke-2026-11-23.log
run "4. validate-spec: all E1-E3 specs (counts must match §4.4)" "${BENCH[@]}" rmqbench validate-spec experiments/e1_peak_throughput_single.yaml experiments/e1_peak_throughput_cluster3.yaml experiments/e2_latency_vs_load_single.yaml experiments/e2_latency_vs_load_cluster3.yaml experiments/e3_burst_overload_single.yaml experiments/e3_concurrency_single.yaml experiments/e3_disk_alarm_single.yaml
for s in e1_peak_throughput_single e1_peak_throughput_cluster3 e2_latency_vs_load_single e2_latency_vs_load_cluster3 e3_burst_overload_single e3_concurrency_single e3_disk_alarm_single; do
  run "5. plan $s" sh -c "docker exec bench rmqbench plan experiments/$s.yaml | head -3"
done
run "6. broker config in force (DEV-010/011)" sh -c "docker exec rabbit1 rabbitmqctl eval 'application:get_env(rabbit, quorum_tick_interval).' | tail -1; grep total_memory docker/rabbitmq/90-bench-base.conf"
run "7. analyze pilots" "${BENCH[@]}" rmqbench analyze --raw results/pilot/raw --out $P
py "8. pilot runs: validity and key metrics" "r=pd.read_csv('$P/runs.csv'); print(r[['experiment','label','status','valid','flags','consumed_mean','p50_ms','p99_ms','sent','lost','unknown','duplicates','drain_status','outage_s','recv_rate_mean','perftest_coverage','broker_mem_peak_mib']].to_string())"
py "9. E3 W4 overload: queue growth rate and drain (acceptance)" "t=pd.read_csv('$P/timeseries.csv'); o=t[t.label.str.startswith('overload')]
for lab,g in o.groupby('label'):
    g=g.sort_values('second').set_index('second'); a,b=g.depth.get(20),g.depth.get(60)
    print(lab, 'depth@20s', a, 'depth@60s', b, 'growth msg/s', (b-a)/40 if a==a and b==b else None, 'max', g.depth.max(), 'last', g.depth.dropna().iloc[-1])
print('depth sample-to-sample changes (should change every second, not every 5 s):')
g=o[o.label=='overload-quorum'].sort_values('second'); print(g.depth.diff().iloc[10:25].tolist())"
py "10. E3 disk alarm: confirm stall and disk_free_alarm (acceptance)" "import glob,json
from rmqbench.metrics.load import load_run
from rmqbench.metrics.flags import node_alarm_seen
for d in sorted(glob.glob('results/pilot/raw/e3_disk_alarm_single/*/rep1')):
    r=load_run(d); print(r.meta['label'], 'disk_free_alarm in node_samples:', node_alarm_seen(r,'disk_free_alarm'))
r=pd.read_csv('$P/runs.csv'); print(r[r.experiment=='e3_disk_alarm_single'][['label','outage_s','t_publish_resumed_s','lost','unknown','unknown_delivered','unknown_undelivered']].to_string())"
run "11. figures from pilot data" "${BENCH[@]}" rmqbench figures --processed $P --out results/pilot/figures
run "12. figure files" ls -l results/pilot/figures
run "13. overnight script refuses missing Batch B specs (Phase 5)" sh -c "CAFFEINATED=1 bash scripts/overnight.sh B 2>&1 | tail -1"
echo "evidence written to $OUT"
