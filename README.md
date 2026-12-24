# Clave (`/ˈklɑːveɪ/`)

**KV-Cache-Aware Disruption Budgets and Predictive Node Draining for Kubernetes LLM Inference.**

Clave is an open-source Kubernetes controller and eviction admission gate that prevents `kubectl drain`, rolling upgrades, Karpenter consolidation, and Cluster Autoscaler events from triggering cold KV-cache recomputation storms across `vLLM`, `SGLang`, `LMCache`, `Gateway API InferencePool` (`llm-d`), NVIDIA Dynamo, and disaggregated GPU/RDU clusters.

## Why Clave Exists

Kubernetes `PodDisruptionBudget` counts integer pod replicas (`minAvailable`), with zero visibility into how many gigabytes of multi-turn KV context are pinned in accelerator HBM/DRAM or how much inter-pool RDMA/NIXL bandwidth is available. Evicting a warm `vLLM` or `SGLang` decode pod mid-conversation destroys prefix locality, amplifying inter-site or prefill-to-decode KV transfers by **10x+** and driving p99 Time-to-First-Token (TTFT) from milliseconds into multi-second stalls.

Clave introduces **`CacheDisruptionBudget` (`cdb`)** — a non-invasive policy resource you drop next to your existing serving pods in five minutes:

```yaml
apiVersion: clave.io/v1alpha1
kind: CacheDisruptionBudget
metadata:
  name: reasoning-decode-cdb
  namespace: ai-serving
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: vllm-decode
  inferencePoolRef:
    apiGroup: inference.networking.k8s.io
    kind: InferencePool
    name: reasoning-decode-pool
  telemetry:
    driver: lmcache-vllm
    port: 8000
    kvPoolCapacity: 64Gi
  policy:
    maxColdEvictionData: 4Gi
    availableLinkBandwidthGbps: 100
    maxTransferBudget: 250ms
    progressiveDrain:
      markPodDrainingLabel: clave.io/draining
      standbyDeploymentRef:
        name: vllm-decode-standby
        minWarmReplicas: 1
      maxDrainDuration: 10m
      onTimeout: Allow
```

## Supported Serving Engines & Upstream Metrics

| Driver | Native OpenMetrics Scraped by Clave |
| :--- | :--- |
| `vllm` | `vllm:kv_cache_usage_perc` (V1), `vllm:gpu_cache_usage_perc` (v0), `vllm:num_requests_running`, `vllm:num_requests_waiting` |
| `lmcache` | `lmcache_mp_l1_memory_usage_bytes`, `lmcache_mp_lookup_hit_total`, `lmcache_mp_lookup_requested_total` |
| `lmcache-vllm` | Exact `lmcache_mp_l1_memory_usage_bytes` paired with `vllm:num_requests_running` & `vllm:num_requests_waiting` |
| `sglang` | `sglang:token_usage`, `sglang:kv_used_tokens`, `sglang:kv_evictable_tokens`, `sglang:max_total_num_tokens`, `sglang:num_running_reqs`, `sglang:num_queue_reqs` |
| `custom` | Arbitrary OpenMetrics gauge names and byte multipliers via `spec.telemetry.customMetrics` |

## Quickstart

### 1. Build, Vet & Run Unit Tests

```bash
make vet
make test
make build
```

### 2. Inspect Any Live vLLM / SGLang / LMCache Endpoint from the CLI

```bash
./bin/clave inspect-metrics --driver lmcache-vllm --url http://127.0.0.1:8000/metrics --kv-capacity 64Gi
./bin/clave init-cdb --name decode-pool-cdb --app-label vllm-decode --driver lmcache-vllm > cdb.yaml
```

### 3. Install via Helm into Any Kubernetes Cluster

```bash
helm install clave ./charts/clave --namespace clave-system --create-namespace
kubectl apply -f config/samples/vllm-lmcache-cdb.yaml
```

### 4. Run the E2E Conformance & Disaggregated Scale-Across Suite (`test/e2e/`)

```bash
make e2e-local
```

See `docs/ARCHITECTURE.md` for full CRD specifications, Karpenter / Cluster-Autoscaler taint handling, and break-glass operations.

### 5. Test Against Real CPU-Mode `vLLM` + Gateway API `InferencePool` v1 on Kind

Runs unmodified upstream `vLLM` (`arm64` on Apple Silicon or `amd64` on Linux) + `InferencePool` (`inference.networking.k8s.io/v1`):

```bash
make vllm-kind-up
make vllm-kind-verify
make vllm-kind-down
```
