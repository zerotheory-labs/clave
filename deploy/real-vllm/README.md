# Real CPU-Mode `vLLM` + Gateway API `InferencePool` v1 Kind Bundle

Runs unmodified upstream **`vLLM`** (`vllm/vllm-openai-cpu:latest-arm64` / `v0.35.0` on Apple Silicon M-series Macs or `vllm/vllm-openai-cpu:latest` on `x86_64` Linux) behind Kubernetes SIG-Network's **`InferencePool` (`inference.networking.k8s.io/v1`)** and an active NodePort gateway, protected by a **2-replica HA Clave `CacheDisruptionBudget`**.

## Architecture in Kind (`clave-vllm-lab`)

- **3-Node Kind Cluster (`control-plane`, `worker-a`, `worker-b`):** Port `30080 -> 18000` is mapped on `control-plane` so draining either worker never disrupts gateway reachability.
- **2 Real CPU `vLLM` Pods (`vllm-decode-a`, `vllm-decode-b`):** Each serves `HuggingFaceTB/SmolLM2-135M-Instruct` (`--enable-prefix-caching`, `--block-size=32`, `--kv-cache-memory-bytes=536870912`, `--enforce-eager`, `VLLM_CPU_OMP_THREADS_BIND=nobind`, `/dev/shm` `512Mi`, `5Gi` memory limit) on port `8000` with labels `app.kubernetes.io/name: vllm-decode` and `inference.networking.k8s.io/pool-member: active`.
- **Gateway API `InferencePool` v1 (`smollm2-pool`) + Active Gateway (`smollm2-active-gateway`):** Selects only pods carrying `inference.networking.k8s.io/pool-member: active` and exposes OpenAI `/v1/chat/completions` on host port `:18000`.
- **2-Replica HA `clave-controller` + `CacheDisruptionBudget` (`smollm2-vllm-cdb`):** Runs with `coordination.k8s.io/v1` Lease leader election (`--leader-elect=true`), cluster-wide watching (`--watch-namespace=""`), and a validating webhook matching `pods/eviction` on both core and `policy` API groups (`v1`, `v1beta1`). When `kubectl drain` targets `worker-a` mid-stream:
  1. `clave-controller`'s webhook blocks premature eviction (`HTTP 429 Too Many Requests`), synchronously applies `clave.io/draining=true`, and strips `inference.networking.k8s.io/pool-member` from `vllm-decode-a`.
  2. New traffic routes cleanly to `vllm-decode-b` on `worker-b` (`7/7` gateway probes OK) while in-flight completions on `worker-a` finish with zero truncation.
  3. Once `vllm:num_requests_running` reaches `0` across the `sessionQuietPeriod`, Clave unlocks eviction (`HTTP 200`), `kubectl drain` completes, and uncordoning `worker-a` garbage-collects the completed `NodeDrainOperation`.

## Commands

```bash
make vllm-kind-up
make vllm-kind-verify
make vllm-kind-down
```
