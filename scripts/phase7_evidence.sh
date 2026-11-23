#!/usr/bin/env bash
# Phase 7 acceptance evidence (§8 Phase 7) -> docs/evidence/phase-7.txt. Verbatim command output.
# Needs the bench container up (any topology). FRESH_LOG= points at the fresh-clone reproduce-quick log.
set -u
OUT=docs/evidence/phase-7.txt
DIRTY=$(git status --porcelain -- . ':!results' ':!docs/evidence' ':!slides/deck.md' | grep -q . && echo yes || echo no)
BENCH=(docker exec -e "RMQ_GIT_COMMIT=$(git rev-parse HEAD)" bench)
section() { printf '\n==================== %s ====================\n$ %s\n' "$1" "$2" >> "$OUT"; }
run() { local title="$1"; shift; section "$title" "$*"; "$@" >> "$OUT" 2>&1; echo "[exit $?]" >> "$OUT"; }

{
  echo "Phase 7 evidence - slides, demo, documentation, fresh-clone reproduction"
  echo "generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git HEAD:  $(git rev-parse HEAD)  dirty=$DIRTY"
} > "$OUT"

run "1. git log and tags" sh -c "git log --oneline -10; git tag"
run "2. make test" "${BENCH[@]}" pytest -q -m "not integration" -p no:cacheprovider
run "3. make slides (render-deck fails on any unknown key)" make slides
run "4. slide count (must be 12): one PNG per slide rendered by Marp" sh -c "mkdir -p slides/_preview && find slides/_preview -name 'deck.*.png' -delete && docker run --rm -v \"\$PWD\":/home/marp/app \${MARP_IMAGE:-marpteam/marp-cli:v4.5.1} slides/deck.md --theme-set slides/theme.css --images png -o slides/_preview/deck.png --allow-local-files >/dev/null 2>&1; ls slides/_preview/deck.*.png | wc -l; ls -l slides/deck.pdf"
run "5. every number in the deck text comes from key_numbers.json: placeholders in the template" sh -c "grep -o '{{[^}]*}}' slides/deck.template.md | sort -u | wc -l; grep -c '??' slides/deck.md || true"
run "6. figures: all generated, each with the §6.3 caption" sh -c "cut -d, -f1,2 results/pilot/figures/figures_index.csv; for f in results/pilot/figures/*.svg; do grep -q 'Relative comparison on a single laptop' \$f || echo MISSING CAPTION \$f; done; echo caption check done"
run "7. recorded demo runs (results/demo/<utc>, latest)" sh -c "ls -l results/demo/; for d in results/demo/2*/*/*/rep1; do echo \$d; cat \$d/run_complete.json | tr -d '\n '; echo; cat \$d/demo_summary.json 2>/dev/null | tr -d '\n ' | head -c 400; echo; done"
run "8. demo runs twice in a row from a cold start (logs)" sh -c "head -3 results/logs/demo-cold-2.log; grep -h 'run dir' results/logs/demo-run-2.log results/logs/demo-run-3.log"
run "9. demo-replay with every broker stopped (log)" sh -c "tail -12 results/logs/demo-replay.log"
run "10. fresh clone: make reproduce-quick" sh -c "grep -E '^exit|real|passed|VALID|smoke|analyzed' ${FRESH_LOG:-/dev/null} | tail -20"
run "11. fallback video" sh -c "ls -l slides/assets/demo_fallback.mp4 2>&1 || true"
echo "evidence written to $OUT"
