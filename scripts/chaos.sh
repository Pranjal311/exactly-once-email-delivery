#!/usr/bin/env bash
# Runs the chaos test against the local stack. Usage: scripts/chaos.sh [chaos flags]
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker-compose.yml -f docker-compose.chaos.yml up -d --build --wait \
  api-1 api-2 worker-1 worker-2 dispatcher-1 dispatcher-2 provider-1 provider-2 lb
scripts/wait-ready.sh
go run ./cmd/chaos "$@"
