#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
PROD_BIN="${ROOT_DIR}/bin"
E2E_BIN="${ROOT_DIR}/bin/e2e"

echo "[clave-e2e] Starting E2E conformance environment (production clave CLI + OpenMetrics lmcache-vllm scraper against test/e2e/sim)..."
"${E2E_BIN}/rdu-decode" --listen :8091 --rack rack-07 --site metro-rdu-a --tier hbm-hot --seed-sessions 0 &
PID_RDU_A=$!
"${E2E_BIN}/rdu-decode" --listen :8092 --rack rack-11 --site metro-rdu-b --tier dram-warm --seed-sessions 0 &
PID_RDU_B=$!
"${E2E_BIN}/gpu-prefill" --listen :8090 --site core-gpu --nixl-rate-mbps 100 --fiber-rtt-ms 1.0 &
PID_GPU=$!
"${E2E_BIN}/dynamo-router" --listen :8080 --prefill http://127.0.0.1:8090 --decode-primary http://127.0.0.1:8091 --decode-standby http://127.0.0.1:8092 &
PID_ROUTER=$!

cleanup() {
  kill "${PID_RDU_A}" "${PID_RDU_B}" "${PID_GPU}" "${PID_ROUTER}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM
sleep 1

mkdir -p "${ROOT_DIR}/artifacts"
"${E2E_BIN}/clave-bench" \
  --environment "E2E Conformance (OpenMetrics lmcache-vllm + CacheDisruptionBudget Policy)" \
  --router-url http://127.0.0.1:8080 \
  --primary-rdu-url http://127.0.0.1:8091 \
  --standby-rdu-url http://127.0.0.1:8092 \
  --webhook-admin-url "" \
  --sessions 12 \
  --trial-duration 20s \
  --chaos-at 2500ms \
  --trickle-mbps 40 \
  --think-ms 900 \
  --slo-ttft-ms 500 \
  --report-md "${ROOT_DIR}/artifacts/BENCHMARK_REPORT.md" \
  --report-json "${ROOT_DIR}/artifacts/benchmark-results.json"

echo "[clave-e2e] Verifying production 'clave inspect-metrics' CLI against live OpenMetrics endpoint (:8092)..."
"${PROD_BIN}/clave" inspect-metrics --driver lmcache-vllm --url http://127.0.0.1:8092/metrics --kv-capacity 120GB
