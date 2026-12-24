#!/usr/bin/env bash
set -euo pipefail

for cluster in clave-core-gpu clave-metro-rdu-a clave-metro-rdu-b; do
  if kind get clusters | grep -qx "${cluster}"; then
    echo "[clave] deleting Kind cluster ${cluster}..."
    kind delete cluster --name "${cluster}"
  fi
done
