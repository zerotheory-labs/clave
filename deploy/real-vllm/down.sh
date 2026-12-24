#!/usr/bin/env bash
set -euo pipefail

if kind get clusters | grep -qx "clave-vllm-lab"; then
  echo "[clave-vllm] Deleting Kind cluster clave-vllm-lab..."
  kind delete cluster --name "clave-vllm-lab"
fi
