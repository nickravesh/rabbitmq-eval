#!/usr/bin/env bash
# Writes host facts that the bench container cannot see (macOS model, chip, power source)
# to results/host_info.json; meta.json copies them into "host" for every run (§4.6).
set -u
out="${1:-results/host_info.json}"
mkdir -p "$(dirname "$out")"
model=$(sysctl -n hw.model 2>/dev/null || echo "")
chip=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo "")
ncpu=$(sysctl -n hw.ncpu 2>/dev/null || echo 0)
mem=$(sysctl -n hw.memsize 2>/dev/null || echo 0)
macos=$(sw_vers -productVersion 2>/dev/null || echo "")
if pmset -g batt 2>/dev/null | grep -q "AC Power"; then ac=true
elif pmset -g batt >/dev/null 2>&1; then ac=false
else ac=null; fi
cat > "$out" <<JSON
{"model": "$model", "chip": "$chip", "ncpu": $ncpu, "mem_bytes": $mem, "macos": "$macos", "on_ac_power": $ac,
 "captured_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"}
JSON
