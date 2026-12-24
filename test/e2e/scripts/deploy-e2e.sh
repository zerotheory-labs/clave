#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HUB_CTX="kind-clave-core-gpu"
RDU_A_CTX="kind-clave-metro-rdu-a"
RDU_B_CTX="kind-clave-metro-rdu-b"

for ctx in "${HUB_CTX}" "${RDU_A_CTX}" "${RDU_B_CTX}"; do
  kubectl --context "${ctx}" apply -f "${ROOT_DIR}/config/crd/clave.io_crds.yaml"
done

echo "[clave-e2e] Installed CacheDisruptionBudget and NodeDrainOperation CRDs across all 3 E2E clusters."
