#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

create_cluster() {
  local name="$1"
  local cfg="$2"
  if kind get clusters | grep -qx "${name}"; then
    echo "[clave] cluster ${name} already exists, skipping creation"
  else
    echo "[clave] creating Kind cluster ${name}..."
    kind create cluster --name "${name}" --config "${cfg}"
  fi
}

create_cluster "clave-core-gpu"    "${ROOT_DIR}/test/e2e/kind/core-gpu.yaml"
create_cluster "clave-metro-rdu-a" "${ROOT_DIR}/test/e2e/kind/metro-rdu-a.yaml"
create_cluster "clave-metro-rdu-b" "${ROOT_DIR}/test/e2e/kind/metro-rdu-b.yaml"

echo "[clave] registering member cluster kubeconfigs in hub namespace clave-system..."
kubectl --context kind-clave-core-gpu create namespace clave-system --dry-run=client -o yaml | \
  kubectl --context kind-clave-core-gpu apply -f -

for member in clave-metro-rdu-a clave-metro-rdu-b; do
  TMP_KCFG="$(mktemp)"
  kind get kubeconfig --internal --name "${member}" > "${TMP_KCFG}"
  kubectl --context kind-clave-core-gpu -n clave-system create secret generic "member-kubeconfig-${member}" \
    --from-file=kubeconfig="${TMP_KCFG}" --dry-run=client -o yaml | \
    kubectl --context kind-clave-core-gpu apply -f -
  rm -f "${TMP_KCFG}"
done

echo "[clave] all 3 federated Kind clusters are online."
