#!/usr/bin/env bash
set -euo pipefail

DEST_DIR="monitoring/grafana/dashboards"
mkdir -p "$DEST_DIR"

BASE_URL="https://raw.githubusercontent.com/rabbitmq/rabbitmq-server/v4.4.1/deps/rabbitmq_prometheus/docker/grafana/dashboards"

echo "Fetching RabbitMQ-Overview.json..."
curl -sSfL "${BASE_URL}/RabbitMQ-Overview.json" -o "${DEST_DIR}/RabbitMQ-Overview.json"

echo "Fetching RabbitMQ-Quorum-Queues-Raft.json (saved as RabbitMQ-Quorum-Queues.json)..."
curl -sSfL "${BASE_URL}/RabbitMQ-Quorum-Queues-Raft.json" -o "${DEST_DIR}/RabbitMQ-Quorum-Queues.json"

echo "Fetching Erlang-Distribution.json..."
curl -sSfL "${BASE_URL}/Erlang-Distribution.json" -o "${DEST_DIR}/Erlang-Distribution.json"

echo "Official dashboards fetched successfully to $DEST_DIR"
