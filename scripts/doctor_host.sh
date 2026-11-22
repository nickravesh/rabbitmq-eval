#!/usr/bin/env bash
set -euo pipefail

# 1. Docker daemon liveness check
if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker daemon is not running or unreachable." >&2
    exit 1
fi

# 2. Query Docker VM resources
VM_CPUS=$(docker info --format '{{.NCPU}}')
VM_MEM_BYTES=$(docker info --format '{{.MemTotal}}')
VM_MEM_GB=$(awk -v b="$VM_MEM_BYTES" 'BEGIN { printf "%.2f", b / (1024 * 1024 * 1024) }')

echo "=== Host & Docker Doctor Check ==="
echo "Docker VM CPUs:   ${VM_CPUS}"
echo "Docker VM Memory: ${VM_MEM_GB} GiB (${VM_MEM_BYTES} bytes)"

# 3. Host hardware info
if command -v sysctl >/dev/null 2>&1; then
    HOST_CPUS=$(sysctl -n hw.ncpu 2>/dev/null || echo "unknown")
    HOST_MEM_BYTES=$(sysctl -n hw.memsize 2>/dev/null || echo 0)
    HOST_MEM_GB=$(awk -v b="$HOST_MEM_BYTES" 'BEGIN { printf "%.2f", b / (1024 * 1024 * 1024) }')
    echo "Host CPUs:        ${HOST_CPUS}"
    echo "Host Memory:      ${HOST_MEM_GB} GiB"
fi

# 4. Host Hygiene (macOS pmset & caffeinate)
if command -v pmset >/dev/null 2>&1; then
    BATT_INFO=$(pmset -g batt 2>/dev/null || true)
    if echo "$BATT_INFO" | grep -q "Battery Power"; then
        echo "WARNING: Host is currently running on Battery Power. Plug into AC power for consistent benchmarks." >&2
    fi
    if pmset -g 2>/dev/null | grep -q "lowpowermode.*1"; then
        echo "WARNING: macOS Low Power Mode is active. Disable it for accurate benchmark timing." >&2
    fi
fi

if ! pgrep caffeinate >/dev/null 2>&1; then
    echo "NOTICE: 'caffeinate' is not currently running. Recommended: run 'caffeinate -d -m -s -u &' to prevent system sleep during experiments."
fi

# 5. Determine Preset per §3.4
if [ "$VM_CPUS" -ge 8 ]; then
    PRESET_ROW="Row 1 (>=8 CPUs)"
    EXP_BROKER_CPUS="1.5"
    EXP_BROKER_MEM="2g"
    EXP_BENCH_CPUS="3"
    EXP_BENCH_MEM="3g"
    EXP_RATE_SCALE="1.0"
elif [ "$VM_CPUS" -ge 6 ]; then
    PRESET_ROW="Row 2 (6-7 CPUs)"
    EXP_BROKER_CPUS="1.0"
    EXP_BROKER_MEM="2g"
    EXP_BENCH_CPUS="2"
    EXP_BENCH_MEM="3g"
    EXP_RATE_SCALE="0.6"
elif [ "$VM_CPUS" -ge 4 ]; then
    PRESET_ROW="Row 3 (4-5 CPUs)"
    EXP_BROKER_CPUS="0.75"
    EXP_BROKER_MEM="2g"
    EXP_BENCH_CPUS="1.5"
    EXP_BENCH_MEM="3g"
    EXP_RATE_SCALE="0.35"
else
    echo "FATAL: Docker VM CPUs ($VM_CPUS) < 4: cluster experiments are not meaningful." >&2
    exit 1
fi

echo "Chosen Resource Preset: ${PRESET_ROW}"
echo "  BROKER_CPUS = ${EXP_BROKER_CPUS}"
echo "  BROKER_MEM  = ${EXP_BROKER_MEM}"
echo "  BENCH_CPUS  = ${EXP_BENCH_CPUS}"
echo "  BENCH_MEM   = ${EXP_BENCH_MEM}"
echo "  RATE_SCALE  = ${EXP_RATE_SCALE}"

# 6. Ensure .env file matches preset
if [ ! -f .env ]; then
    if [ -f .env.example ]; then
        echo "Creating .env from .env.example..."
        cp .env.example .env
    else
        cat <<EOF > .env
BROKER_CPUS=${EXP_BROKER_CPUS}
BROKER_MEM=${EXP_BROKER_MEM}
BENCH_CPUS=${EXP_BENCH_CPUS}
BENCH_MEM=${EXP_BENCH_MEM}
RATE_SCALE=${EXP_RATE_SCALE}
EOF
    fi
fi

# Validate .env values
ENV_BROKER_CPUS=$(grep -E '^BROKER_CPUS=' .env | cut -d= -f2 | tr -d ' "')
ENV_BENCH_CPUS=$(grep -E '^BENCH_CPUS=' .env | cut -d= -f2 | tr -d ' "')
ENV_RATE_SCALE=$(grep -E '^RATE_SCALE=' .env | cut -d= -f2 | tr -d ' "')

if [ "$ENV_BROKER_CPUS" != "$EXP_BROKER_CPUS" ] || [ "$ENV_BENCH_CPUS" != "$EXP_BENCH_CPUS" ]; then
    echo "WARNING: .env values (BROKER_CPUS=$ENV_BROKER_CPUS, BENCH_CPUS=$ENV_BENCH_CPUS) do not match recommended preset (BROKER_CPUS=$EXP_BROKER_CPUS, BENCH_CPUS=$EXP_BENCH_CPUS)." >&2
fi

echo "Environment verification: OK"
echo "OK"
