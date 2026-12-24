#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUNDLE_DIR="${ROOT_DIR}/deploy/real-vllm"
CLUSTER_NAME="clave-vllm-lab"
CTX="kind-${CLUSTER_NAME}"
CONTROLLER_IMAGE="${CONTROLLER_IMAGE:-ghcr.io/clave-io/clave-controller:v0.1.0-alpha.1}"

ARCH="$(uname -m)"
if [[ "${ARCH}" == "arm64" || "${ARCH}" == "aarch64" ]]; then
  VLLM_CPU_IMAGE="${VLLM_CPU_IMAGE:-vllm/vllm-openai-cpu:latest-arm64}"
else
  VLLM_CPU_IMAGE="${VLLM_CPU_IMAGE:-vllm/vllm-openai-cpu:latest}"
fi

echo "[clave-vllm] Host arch=${ARCH} -> selecting real CPU vLLM image: ${VLLM_CPU_IMAGE}"

echo "[clave-vllm] Building production clave-controller image (${CONTROLLER_IMAGE})..."
docker build -t "${CONTROLLER_IMAGE}" -f "${ROOT_DIR}/Dockerfile" "${ROOT_DIR}"

if ! kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  kind create cluster --name "${CLUSTER_NAME}" --config "${BUNDLE_DIR}/kind-cluster.yaml"
fi

echo "[clave-vllm] Loading production clave-controller image into ${CLUSTER_NAME}..."
kind load docker-image "${CONTROLLER_IMAGE}" --name "${CLUSTER_NAME}"

echo "[clave-vllm] Installing Clave CRDs and Gateway API Inference Extension InferencePool v1 CRD..."
kubectl --context "${CTX}" apply -f "${ROOT_DIR}/config/crd/clave.io_crds.yaml"
kubectl --context "${CTX}" apply -f "${BUNDLE_DIR}/00-gaie-inferencepool-crd.yaml"

echo "[clave-vllm] Bootstrapping webhook TLS secret & deploying HA clave-controller (2 replicas + Lease leader election)..."
CERT_DIR="$(mktemp -d)"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -keyout "${CERT_DIR}/ca.key" -out "${CERT_DIR}/ca.crt" \
  -subj "/CN=clave-webhook-ca" >/dev/null 2>&1
cat > "${CERT_DIR}/ext.cnf" <<EOF
subjectAltName = DNS:clave-webhook,DNS:clave-webhook.clave-system,DNS:clave-webhook.clave-system.svc,DNS:clave-webhook.clave-system.svc.cluster.local
EOF
openssl req -newkey rsa:2048 -nodes \
  -keyout "${CERT_DIR}/tls.key" -out "${CERT_DIR}/tls.csr" \
  -subj "/CN=clave-webhook.clave-system.svc" >/dev/null 2>&1
openssl x509 -req -in "${CERT_DIR}/tls.csr" \
  -CA "${CERT_DIR}/ca.crt" -CAkey "${CERT_DIR}/ca.key" -CAcreateserial \
  -out "${CERT_DIR}/tls.crt" -days 365 -extfile "${CERT_DIR}/ext.cnf" >/dev/null 2>&1
CA_BUNDLE="$(base64 < "${CERT_DIR}/ca.crt" | tr -d '\n')"

kubectl --context "${CTX}" create namespace clave-system --dry-run=client -o yaml | kubectl --context "${CTX}" apply -f -
kubectl --context "${CTX}" -n clave-system create secret tls clave-webhook-tls \
  --cert="${CERT_DIR}/tls.crt" --key="${CERT_DIR}/tls.key" --dry-run=client -o yaml | kubectl --context "${CTX}" apply -f -
rm -rf "${CERT_DIR}"

sed -e "s|__CA_BUNDLE__|${CA_BUNDLE}|g" "${BUNDLE_DIR}/04-clave-controller.yaml.tmpl" | kubectl --context "${CTX}" apply -f -
kubectl --context "${CTX}" -n clave-system rollout status deployment/clave-controller --timeout=90s

echo "[clave-vllm] Deploying 2 real CPU-mode vLLM pods (SmolLM2-135M-Instruct, --enable-prefix-caching)..."
sed -e "s|__VLLM_CPU_IMAGE__|${VLLM_CPU_IMAGE}|g" "${BUNDLE_DIR}/01-vllm-cpu-pool.yaml.tmpl" | kubectl --context "${CTX}" apply -f -

if [[ "${USE_LLMD_HELM:-false}" == "true" ]] && command -v helm >/dev/null 2>&1; then
  echo "[clave-vllm] Installing upstream llm-d-router-standalone via Helm OCI..."
  helm upgrade --install smollm2-pool oci://ghcr.io/llm-d/charts/llm-d-router-standalone \
    --kube-context "${CTX}" -n ai-serving \
    -f "${BUNDLE_DIR}/llm-d-router-values.yaml"
else
  echo "[clave-vllm] Applying Gateway API InferencePool v1 + GAIE lwepp v1.6.2 + active-member Service (:18000)..."
  kubectl --context "${CTX}" apply -f "${BUNDLE_DIR}/02-inferencepool-lwepp.yaml"
fi

kubectl --context "${CTX}" apply -f "${BUNDLE_DIR}/03-clave-cdb.yaml"

echo "[clave-vllm] Waiting for real vLLM pods to download SmolLM2-135M weights and pass /health (first pull may take 2-4 min)..."
kubectl --context "${CTX}" -n ai-serving rollout status deployment/vllm-decode-a --timeout=420s
kubectl --context "${CTX}" -n ai-serving rollout status deployment/vllm-decode-b --timeout=420s

echo ""
echo "[clave-vllm] Ready! OpenAI endpoint available at http://127.0.0.1:18000/v1/chat/completions"
echo "Run 'make vllm-kind-verify' to test live streaming + kubectl drain protection."
