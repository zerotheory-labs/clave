#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-apply}"

NODES=(
  "clave-core-gpu-worker:0.5ms:100mbit"
  "clave-metro-rdu-a-worker:0.5ms:100mbit"
  "clave-metro-rdu-a-worker2:0.5ms:100mbit"
  "clave-metro-rdu-b-worker:0.6ms:100mbit"
)

for entry in "${NODES[@]}"; do
  IFS=":" read -r container delay rate <<< "${entry}"
  if ! docker ps --format '{{.Names}}' | grep -qx "${container}"; then
    echo "[shape-links] container ${container} not running, skipping"
    continue
  fi

  docker exec "${container}" tc qdisc del dev eth0 root 2>/dev/null || true

  if [[ "${MODE}" == "apply" ]]; then
    echo "[shape-links] applying delay=${delay} rate=${rate} on ${container} (eth0)..."
    docker exec "${container}" tc qdisc add dev eth0 root handle 1: netem delay "${delay}"
    docker exec "${container}" tc qdisc add dev eth0 parent 1:1 handle 10: tbf rate "${rate}" burst 256kbit latency 400ms
  else
    echo "[shape-links] cleared tc qdisc on ${container}"
  fi
done
