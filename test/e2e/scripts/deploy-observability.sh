#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HUB_CTX="kind-clave-core-gpu"

RDU_A_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' clave-metro-rdu-a-worker)"
RDU_B_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' clave-metro-rdu-b-worker)"

echo "[clave-obs] deploying federated Prometheus + Grafana on ${HUB_CTX} (scraping RDU-A=${RDU_A_IP}, RDU-B=${RDU_B_IP})..."

kubectl --context "${HUB_CTX}" create namespace clave-observability --dry-run=client -o yaml | \
  kubectl --context "${HUB_CTX}" apply -f -

kubectl --context "${HUB_CTX}" -n clave-observability create configmap grafana-dashboard-clave \
  --from-file=clave.json="${ROOT_DIR}/test/e2e/observability/grafana-dashboard-clave.json" \
  --dry-run=client -o yaml | kubectl --context "${HUB_CTX}" apply -f -

sed -e "s|__RDU_A_NODE_IP__|${RDU_A_IP}|g" \
    -e "s|__RDU_B_NODE_IP__|${RDU_B_IP}|g" \
    "${ROOT_DIR}/test/e2e/observability/k8s-observability.yaml.tmpl" | kubectl --context "${HUB_CTX}" apply -f -

kubectl --context "${HUB_CTX}" -n clave-observability rollout status deployment/prometheus --timeout=120s
kubectl --context "${HUB_CTX}" -n clave-observability rollout status deployment/grafana --timeout=120s

echo ""
echo "[clave-obs] Federated observability online:"
echo "  Grafana Dashboard: http://127.0.0.1:13000/d/clave-sre-main/clave-disaggregated-inference-reliability"
echo "  Prometheus UI:     http://127.0.0.1:19090"
