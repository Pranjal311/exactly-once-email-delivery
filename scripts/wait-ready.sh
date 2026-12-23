#!/usr/bin/env bash
# Waits until the seed job has finished successfully and the API answers
# through the load balancer. (`docker compose up --wait` can't be used: it
# treats one-shot jobs that exited 0, like migrate and seed, as failures.)
set -euo pipefail
cd "$(dirname "$0")/.."
for _ in $(seq 1 180); do
  state=$(docker compose ps -a seed --format '{{.State}} {{.ExitCode}}' 2>/dev/null || true)
  case "$state" in
    "exited 0")
      if curl -sf localhost:8080/healthz >/dev/null && curl -sf localhost:8090/healthz >/dev/null; then
        echo "ready: seed complete, api on :8080, provider on :8090"; exit 0
      fi ;;
    exited*) echo "seed failed:"; docker compose logs seed | tail -20; exit 1 ;;
  esac
  sleep 2
done
echo "timed out waiting for the stack"; exit 1
