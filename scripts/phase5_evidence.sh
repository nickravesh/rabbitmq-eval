#!/usr/bin/env bash
# Phase 5 acceptance evidence (§8 Phase 5, §7.4) -> docs/evidence/phase-5.txt. Verbatim command output.
# Run with the cluster topology up (the single-node fault pilots are read from results/pilot/raw).
set -u
OUT=docs/evidence/phase-5.txt
# git state of code and docs, taken before this script writes anything; regenerated outputs under
# results/ and docs/evidence/ are excluded (re-running analyze/figures rewrites them).
DIRTY=$(git status --porcelain -- . ':!results' ':!docs/evidence' | grep -q . && echo yes || echo no)
BENCH=(docker exec -e "RMQ_GIT_COMMIT=$(git rev-parse HEAD)" -e "RMQ_GIT_DIRTY=$([ "$DIRTY" = yes ] && echo 1 || echo 0)" bench)
P=results/pilot/processed
FAULT_SPECS="experiments/e5_broker_crash_single.yaml experiments/e6_leader_kill_cluster3.yaml experiments/e6_quorum_loss_cluster3.yaml experiments/e7_consumer_crash_single.yaml"
section() { printf '\n==================== %s ====================\n$ %s\n' "$1" "$2" >> "$OUT"; }
run() { local title="$1"; shift; section "$title" "$*"; "$@" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }
py() { local title="$1" code="$2"; section "$title" "python: $code"; "${BENCH[@]}" python -c "import pandas as pd; pd.set_option('display.width',250); pd.set_option('display.max_rows',200); pd.set_option('display.max_columns',40); $code" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }

{
  echo "Phase 5 evidence - fault experiments E5-E7 and cluster pilots (specs, one-rep pilots, figures)"
  echo "generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git HEAD:  $(git rev-parse HEAD)  dirty=$DIRTY"
} > "$OUT"

run "1. git log" git log --oneline -8
run "2. make test" "${BENCH[@]}" pytest -q -m "not integration" -p no:cacheprovider
run "3. validate-spec: fault specs (counts must match §4.4: 30, 10, 5, 10)" "${BENCH[@]}" rmqbench validate-spec $FAULT_SPECS
run "4. analyze pilots" "${BENCH[@]}" rmqbench analyze --raw results/pilot/raw --out $P
py "5. fault + cluster pilot runs: validity, reliability, recovery" "r=pd.read_csv('$P/runs.csv'); r=r[r.experiment.str.startswith(('e5','e6','e7','e1_peak_throughput_cluster3','e2_latency_vs_load_cluster3'))]
print(r[['experiment','label','status','valid','flags','sent','acked','lost','lost_unconfirmed_mode','unknown','unknown_delivered','unknown_undelivered','duplicates','redelivered_rows','drain_status']].to_string())
print(r[r.fault_name.notna()][['experiment','label','outage_s','t_publish_resumed_s','client_reconnect_s','consume_stall_s','t_consume_resumed_s','t_recovered_s','t_drained_s','fault_invisible','never_resumed','no_dip','no_backlog']].to_string())"
py "6. spot-check one message by hand per fault experiment (§8 Phase 5): join publish and delivery logs directly" "import glob
for exp in ['e5_broker_crash_single','e6_leader_kill_cluster3','e6_quorum_loss_cluster3','e7_consumer_crash_single']:
    for d in sorted(glob.glob(f'results/pilot/raw/{exp}/*/rep1'))[:1]:
        pub=pd.concat([pd.read_parquet(f) for f in glob.glob(d+'/producer-*.parquet')])
        dl=pd.concat([pd.read_parquet(f) for f in glob.glob(d+'/consumer-*.part*.parquet')])
        cnt=dl.groupby(['producer_id','seq']).size().rename('count')
        j=pub.set_index(['producer_id','seq']).join(cnt).fillna({'count':0})
        acked=j[j.outcome==1]
        print(exp, d.split('/')[-2], 'sent', len(j), 'acked', len(acked), 'lost(by hand)', int((acked['count']==0).sum()),
              'unknown', int((j.outcome==3).sum()), 'duplicates(by hand)', int((j['count']-1).clip(lower=0).sum()))
        m=acked.iloc[len(acked)//2]; key=m.name
        rows=dl[(dl.producer_id==key[0])&(dl.seq==key[1])]
        print('   message', key, 'outcome', int(m.outcome), 'deliveries', len(rows), rows[['consumer_id','redelivered']].to_dict('records'))"
py "7. F5 acceptance: producers stall after both kills and resume after the first start (+30 s)" "import glob,json
from rmqbench.metrics.load import load_run
r=pd.read_csv('$P/runs.csv'); f=r[r.experiment=='e6_quorum_loss_cluster3']
print(f[['label','outage_start_s','outage_end_s','outage_s','t_publish_resumed_s','never_resumed','unknown','lost']].to_string())
for d in glob.glob('results/pilot/raw/e6_quorum_loss_cluster3/*/rep1'):
    for line in open(d+'/events-orchestrator.jsonl'):
        e=json.loads(line)
        if e['event']=='fault_step': print('  fault_step', e['data']['action'], e['data']['target'], 'ok', e['data']['ok'])
print('acceptance: outage_start <= 1 s after t_f and 30 s <= t_publish_resumed_s < 60 s:',
      bool(((f.outage_start_s<=1)&(f.t_publish_resumed_s>=30)&(f.t_publish_resumed_s<60)).all()))"
py "8. F6 acceptance: duplicates <= prefetch (100) and lost == 0" "r=pd.read_csv('$P/runs.csv'); f=r[r.experiment=='e7_consumer_crash_single']
print(f[['label','prefetch','lost','duplicates','dup_messages','redelivered_rows']].to_string())
print('acceptance:', bool(((f.duplicates<=f.prefetch)&(f.lost==0)).all()))"
py "9. E1/E2 cluster3 pilots valid" "r=pd.read_csv('$P/runs.csv'); c=r[r.experiment.isin(['e1_peak_throughput_cluster3','e2_latency_vs_load_cluster3'])]
print(c[['experiment','label','status','valid','flags','consumed_mean','recv_rate_mean','p50_ms','p99_ms','lost']].to_string()); print('all valid:', bool(c.valid.all()), 'n', len(c))"
run "10. figures from pilot data" "${BENCH[@]}" rmqbench figures --processed $P --out results/pilot/figures
run "11. fault figure files" sh -c "ls -l results/pilot/figures | grep -E 'fault_timeline|recovery|reliability'"
run "12. overnight script now finds Batch B and C specs (dry run of the spec check)" sh -c "for s in experiments/e5_broker_crash_single.yaml experiments/e7_consumer_crash_single.yaml $FAULT_SPECS; do test -f \$s && echo found \$s; done | sort -u"
echo "evidence written to $OUT"
