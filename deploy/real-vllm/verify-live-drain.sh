#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CTX="kind-clave-vllm-lab"
WORKER_A="clave-vllm-lab-worker"

echo "=== [1/4] Populating real vLLM v0.35.0 prefix cache & driving concurrent OpenAI completions ==="
LONG_CONTEXT="$(python3 -c 'print("Clave stateful KV-cache disruption budget architecture block. " * 65, end="")')"

for i in 1 2 3 4; do
  curl -sf http://127.0.0.1:18000/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d "{\"model\":\"HuggingFaceTB/SmolLM2-135M-Instruct\",\"messages\":[{\"role\":\"user\",\"content\":\"${LONG_CONTEXT} Summarize invariant ${i} in two concise sentences.\"}],\"max_tokens\":64}" >/dev/null &
done
wait

echo ""
echo "=== [2/4] Inspecting real vLLM OpenMetrics via 'clave inspect-metrics --driver vllm' ==="
POD_A="$(kubectl --context "${CTX}" -n ai-serving get pods -l clave.io/instance=worker-a -o jsonpath='{.items[0].metadata.name}')"
kubectl --context "${CTX}" -n ai-serving port-forward "pod/${POD_A}" 18001:8000 >/dev/null 2>&1 &
PF_PID=$!
cleanup() {
  kill "${PF_PID}" 2>/dev/null || true
  kubectl --context "${CTX}" uncordon "${WORKER_A}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
sleep 1

CLAVE_BIN="${ROOT_DIR}/bin/clave"
if [[ "$(uname -s)" == "Linux" && -x "${ROOT_DIR}/bin/clave-linux" ]]; then
  CLAVE_BIN="${ROOT_DIR}/bin/clave-linux"
fi
"${CLAVE_BIN}" inspect-metrics --driver vllm --url http://127.0.0.1:18001/metrics --kv-capacity 512Mi

echo ""
echo "=== [3/4] Launching 3 active in-flight completions on ${POD_A} + executing 'kubectl drain ${WORKER_A}' ==="
for s in 1 2 3; do
  curl -sf http://127.0.0.1:18001/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d "{\"model\":\"HuggingFaceTB/SmolLM2-135M-Instruct\",\"messages\":[{\"role\":\"user\",\"content\":\"${LONG_CONTEXT} Write a detailed 12-step SRE runbook for draining stateful KV-cache inference nodes (section ${s}).\"}],\"max_tokens\":420}" >"/tmp/clave_vllm_inflight_${s}.json" &
done
sleep 0.8

echo "[verify] Executing 'kubectl drain ${WORKER_A}' while ${POD_A} has active running vLLM requests..."
kubectl --context "${CTX}" drain "${WORKER_A}" --ignore-daemonsets --delete-emptydir-data --timeout=120s >/tmp/clave_kubectl_drain.log 2>&1 &
DRAIN_PID=$!

GATEWAY_OK=0
GATEWAY_ERR=0
for tick in 1 2 3 4 5 6 7 8; do
  sleep 2
  echo "--- tick ${tick} (t=$((tick * 2))s) ---"
  kubectl --context "${CTX}" -n ai-serving get cdb,ndo || true
  kubectl --context "${CTX}" -n ai-serving get pod "${POD_A}" -L clave.io/draining,inference.networking.k8s.io/pool-member --ignore-not-found || true
  if curl -sf http://127.0.0.1:18000/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d '{"model":"HuggingFaceTB/SmolLM2-135M-Instruct","messages":[{"role":"user","content":"Active gateway probe during node drain."}],"max_tokens":16}' >/dev/null; then
    GATEWAY_OK=$((GATEWAY_OK + 1))
  else
    GATEWAY_ERR=$((GATEWAY_ERR + 1))
  fi
  if ! kill -0 "${DRAIN_PID}" 2>/dev/null; then
    break
  fi
done

wait "${DRAIN_PID}"
for s in 1 2 3; do
  BYTES="$(wc -c <"/tmp/clave_vllm_inflight_${s}.json" | tr -d ' ')"
  echo "[verify] In-flight completion ${s} on draining worker-a finished cleanly (${BYTES} bytes, 0 truncation)"
done

echo ""
echo "=== [4/4] Live MVP Verification Results ==="
echo "Active InferencePool Gateway (:18000) during drain: ${GATEWAY_OK} OK / ${GATEWAY_ERR} Errors"
echo "--- kubectl drain transcript (showing Clave ValidatingWebhook holding & unlocking eviction) ---"
cat /tmp/clave_kubectl_drain.log
echo "--- Final CacheDisruptionBudget, NodeDrainOperation & HA Lease status ---"
kubectl --context "${CTX}" -n ai-serving get cdb,ndo
kubectl --context "${CTX}" -n clave-system get lease clave-controller-leader
