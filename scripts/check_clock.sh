#!/usr/bin/env bash
set -euo pipefail

# 1. Resolve PYTHON_IMAGE from versions.env if unset
if [ -z "${PYTHON_IMAGE:-}" ]; then
    if [ -f "docker/versions.env" ]; then
        # shellcheck disable=SC1091
        source docker/versions.env
    else
        PYTHON_IMAGE="python:3.15.2-slim-trixie"
    fi
fi

# 2. Ensure bench container is running
if ! docker ps -q --filter "name=^bench$" | grep -q .; then
    echo "ERROR: 'bench' container is not running. Please run 'make up-single' or 'make build' first." >&2
    exit 1
fi

echo "[check_clock] Reading clock from 'bench' container..."
READING1=$(docker exec bench python src/rmqbench/tools/clock_probe.py)

echo "[check_clock] Reading clock from transient container (${PYTHON_IMAGE})..."
docker run --rm \
    -v "$PWD":/app \
    -w /app \
    -e PYTHONPATH=/app/src \
    "$PYTHON_IMAGE" \
    python src/rmqbench/tools/clock_probe.py --compare-json "$READING1"
