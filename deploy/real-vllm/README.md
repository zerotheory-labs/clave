# Real CPU-Mode `vLLM` + Gateway API `InferencePool` v1 Kind Bundle

Runs unmodified upstream **`vLLM`** (`vllm/vllm-openai-cpu:latest-arm64` on Apple Silicon M-series Macs or `vllm/vllm-openai-cpu:latest` on `x86_64` Linux) behind Kubernetes SIG-Network's **`InferencePool` (`inference.networking.k8s.io/v1`)** and **`llm-d-router` / `lwepp`**, protected by **Clave's `CacheDisruptionBudget`**.

## Architecture in Kind (`clave-vllm-lab`)

- **2 Worker Nodes (`worker-a`, `worker-b`):** Each hosts one real `vLLM` pod serving `HuggingFaceTB/SmolLM2-135M-Instruct` (`--enable-prefix-caching`, `VLLM_CPU_KVCACHE_SPACE=1` GiB) on port `8000` with labels `app.kubernetes.io/name: vllm-decode` and `inference.networking.k8s.io/pool-member: active`.
- **Gateway API `InferencePool` v1 (`smollm2-pool`):** Selects only pods carrying `inference.networking.k8s.io/pool-member: active`. When `llm-d` Helm OCI (`oci://ghcr.io/llm-d/charts/llm-d-router-standalone`) is available, `up.sh` installs `llm-d-router-standalone` with laptop-safe resource requests (`200m` CPU / `512Mi` RAM); otherwise it deploys the official `registry.k8s.io/gateway-api-inference-extension/lwepp:v1.6.0` Endpoint Picker + Service routing to active `InferencePool` members on host port `:18000`.
- **Clave `CacheDisruptionBudget` (`smollm2-vllm-cdb`):** Scrapes real `vllm:kv_cache_usage_perc` and `vllm:num_requests_running` from `:8000/metrics`. When `kubectl drain` targets `worker-a` mid-stream:
  1. `clave-controller`'s webhook blocks premature `policy/v1` eviction (`HTTP 429 Too Many Requests`) so active token streaming is not severed.
  2. `NodeDrainOperation` removes `inference.networking.k8s.io/pool-member: active` from `vllm-decode-a`, steering all new requests cleanly to `vllm-decode-b` on `worker-b`.
  3. Once `vllm:num_requests_running` reaches `0` across the `10s` `sessionQuietPeriod`, Clave unlocks eviction and `kubectl drain`'s built-in retry completes with zero dropped streams.

## Commands

```bash
make vllm-kind-up
make vllm-kind-verify
make vllm-kind-down
```
