# Clave Technical Architecture (`clave.io/v1alpha1`)

**Clave** (`/ˈklɑːveɪ/`) is an open-source Kubernetes disruption and lifecycle controller for stateful LLM inference. It introduces **`CacheDisruptionBudget` (`cdb`)** — a KV-cache-aware companion to `PodDisruptionBudget` that protects `vLLM`, `SGLang`, `LMCache`, `Gateway API InferencePool` (`llm-d`), NVIDIA Dynamo, and disaggregated GPU/RDU clusters during node drains, rolling upgrades, and Karpenter consolidation.

## 1. Motivation: The Upstream State-Blindness Gap

Modern Kubernetes LLM serving stacks route requests based on prefix-cache locality (`Gateway API Inference Extension InferencePool` v1 and `llm-d-router`), tier gigabytes of attention state across HBM, host DRAM, and RDMA/NIXL (`LMCache`), and disaggregate prefill from decode across hardware pools. However, **cluster lifecycle operations remain completely state-blind**:

- **`PodDisruptionBudget` (PDB)** evaluates only integer replica counts (`minAvailable` / `maxUnavailable`). Evicting a `vLLM` or `SGLang` pod holding active multi-turn KV context destroys session locality, triggering cold prefill recomputation storms and multi-second Time-to-First-Token (TTFT) spikes across remaining replicas or inter-site links.
- **Pod Finalizers Fire Too Late:** Once `DELETE` sets `metadata.deletionTimestamp` on a Pod, Kubernetes immediately marks endpoints `terminating` in `EndpointSlices` and sends `SIGTERM`, breaking active sessions before a finalizer controller can drain or pre-warm state.
- **Orphaned Cache Lifecycle:** Upstream routing (`InferencePool` / `llm-d`) and caching (`LMCache` multiprocess `lmcache_mp_*` telemetry) expose rich OpenMetrics gauges, while node autoscalers (`Karpenter`, `Cluster Autoscaler`) and operators (`kubectl drain`) speak only the Kubernetes **`policy/v1` Eviction API** and Node taints/conditions.

Clave bridges those two planes without wrapping or replacing your model server.

## 2. System Architecture

```mermaid
flowchart TB
  Actors["kubectl drain / Karpenter / Cluster Autoscaler"] -->|"1. Node unschedulable or disruption taint"| API["Kubernetes API Server"]
  Actors -->|"2. CREATE pods/eviction (policy/v1)"| API

  API -->|"ValidatingWebhookConfiguration"| Webhook["clave-controller: Eviction Admission Webhook"]
  API -->|"Watch Nodes, Pods, CDBs, NDOs"| Reconciler["clave-controller: CDB & NodeDrain Reconciler"]

  Webhook -->|"Consults live state & lease"| Reconciler
  Reconciler -->|"3. Scrape /metrics (OpenMetrics 0.0.4)"| Pods["Serving Pods (vLLM / SGLang / LMCache)"]
  Reconciler -->|"4a. Remove InferencePool active-member label"| Pool["Gateway API InferencePool v1 / llm-d-router"]
  Reconciler -->|"4b. Scale standby Deployment or invoke warm hook"| Standby["Warm Standby Replicas / Tiered Memory"]
```

### Repository Boundaries

- **Production Control Plane (`api/`, `pkg/`, `cmd/clave-controller`, `cmd/clave`, `charts/clave`, `config/`):** Vendor-neutral Kubernetes controller, admission webhook, OpenMetrics parsers, and CLI. Zero simulator imports exist anywhere in production binaries.
- **Real `vLLM` + Gateway API `InferencePool` v1 Kind Bundle (`deploy/real-vllm/`):** Deploys multi-node Kind with official CPU-mode `vLLM` (`vllm/vllm-openai-cpu:latest-arm64` on Apple Silicon / `latest` on `x86_64`), official `InferencePool` (`inference.networking.k8s.io/v1`), `llm-d-router-standalone` (or GAIE `lwepp`), and Clave gating real `kubectl drain` operations under streaming OpenAI traffic.
- **Disaggregated Scale-Across E2E Harness (`test/e2e/`):** Isolated 1,000:1 wire-physics testbed modeling 100 Gbps multi-rack GPU-prefill + RDU-decode transfers for CI environments without multi-rack hardware.

## 3. Custom Resource Definitions (`clave.io/v1alpha1`)

### 3.1 `CacheDisruptionBudget` (`cdb`)

Drops alongside any existing `Deployment`, `StatefulSet`, `LeaderWorkerSet`, `KServe LLMInferenceService`, or `InferencePool`:

```yaml
apiVersion: clave.io/v1alpha1
kind: CacheDisruptionBudget
metadata:
  name: smollm2-vllm-cdb
  namespace: ai-serving
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: vllm-decode
  inferencePoolRef:
    apiGroup: inference.networking.k8s.io
    kind: InferencePool
    name: smollm2-pool
  telemetry:
    driver: vllm                  # vllm | lmcache | lmcache-vllm | sglang | custom
    port: 8000
    path: /metrics
    kvPoolCapacity: 1Gi
  policy:
    maxColdEvictionData: 16Mi
    availableLinkBandwidthGbps: 10
    maxTransferBudget: 50ms
    progressiveDrain:
      markPodDrainingLabel: clave.io/draining
      removePodLabelOnDrain: inference.networking.k8s.io/pool-member
      standbyDeploymentRef:
        name: vllm-decode-standby
        minWarmReplicas: 1
      sessionQuietPeriod: 10s     # Grace window after activeRequests == 0 for multi-turn sessions to re-pin
      maxDrainDuration: 5m
      onTimeout: Allow            # Allow (fail-open after timeout) | Hold (strict SLO protection)
```

### 3.2 `NodeDrainOperation` (`ndo`) & Passive Prefix-Cache Handling

When `kubectl drain`, Karpenter (`karpenter.sh/disrupted`), or Cluster Autoscaler (`ToBeDeletedByClusterAutoscaler`) targets a node hosting CDB-matched pods, `clave-controller` creates and reconciles a `NodeDrainOperation` through five phases:

1. **`Detected`:** Evaluates live pod OpenMetrics (`PinnedKVBytes`, `ActiveRequests`, `QueuedRequests`). Immediate eviction is permitted only if zero requests are running and pinned KV state is already below budget.
2. **`IsolatingEndpoints`:** Patches matched pods on the draining node to add `clave.io/draining: "true"` and remove `removePodLabelOnDrain` (for example `inference.networking.k8s.io/pool-member`). `InferencePool` and `llm-d-router` immediately stop routing new sessions to the draining pod while active HTTP token streams finish undisturbed.
3. **`PreWarmingStandby`:** Scales any referenced `standbyDeploymentRef` to `minWarmReplicas` and invokes optional `preWarmWebhookURL` hooks (such as LMCache P2P block replication).
4. **`DrainingSessions`:** Polls pod OpenMetrics until `ActiveRequests == 0` and `QueuedRequests == 0`. Because engines like `vLLM` (`--enable-prefix-caching`) and `SGLang` retain passive LRU prefix blocks in memory even after requests complete, Clave enforces `sessionQuietPeriod` (default `15s`) once isolated and idle so subsequent turns of multi-turn sessions re-pin onto healthy `InferencePool` replicas before permitting eviction.
5. **`EvictionPermitted`:** Marks `.status.evictionPermitted = true` and emits a `CacheDrainComplete` Kubernetes Event. `kubectl drain`'s built-in retry loop succeeds immediately with zero dropped streams.

## 4. Upstream OpenMetrics Drivers (`pkg/telemetry`)

| Driver Name | Upstream Metrics Scraped | KV Byte Calculation | In-Flight Request Signal |
| :--- | :--- | :--- | :--- |
| **`vllm`** | `vllm:kv_cache_usage_perc` (V1) & `vllm:gpu_cache_usage_perc` (v0 fallback), `vllm:num_requests_running`, `vllm:num_requests_waiting` | `usage_ratio * spec.telemetry.kvPoolCapacity` | `running + waiting` (summed across label sets) |
| **`lmcache`** | `lmcache_mp_l1_memory_usage_bytes`, `lmcache_mp_lookup_hit_total`, `lmcache_mp_lookup_requested_total` | Exact `lmcache_mp_l1_memory_usage_bytes` gauge | `0` (use `lmcache-vllm` when co-located with vLLM) |
| **`lmcache-vllm`** | Both `lmcache_mp_*` and `vllm:*` on same pod or sidecar | Prefers exact `lmcache_mp_l1_memory_usage_bytes`; falls back to `vllm:kv_cache_usage_perc * kvPoolCapacity` | `vllm:num_requests_running + vllm:num_requests_waiting` |
| **`sglang`** | `sglang:token_usage`, `sglang:kv_used_tokens`, `sglang:kv_evictable_tokens`, `sglang:max_total_num_tokens`, `sglang:num_running_reqs`, `sglang:num_queue_reqs` | `((kv_used + kv_evictable) / max_tokens) * kvPoolCapacity` (or `token_usage * kvPoolCapacity`) | `sglang:num_running_reqs` (across prefill/decode phases) + `sglang:num_queue_reqs` |
| **`custom`** | User-configured gauge names in `spec.telemetry.customMetrics` | `kvUsageMetric * multiplierBytes` | `activeRequestsMetric` |

## 5. Running Against Real CPU-Mode `vLLM` + `InferencePool` v1 on Kind

`deploy/real-vllm/` runs unmodified upstream `vLLM` (`arm64` on Apple Silicon M-series Macs or `amd64` on Linux) alongside Kubernetes SIG-Network's `InferencePool` v1 (`inference.networking.k8s.io/v1`):

```bash
# 1. Boot 3-node Kind cluster, install GAIE InferencePool v1 + llm-d-router/EPP, Clave, and 2 real CPU vLLM pods:
make vllm-kind-up

# 2. Stream real OpenAI /v1/chat/completions requests, trigger `kubectl drain`, and watch Clave hold & progressively drain:
make vllm-kind-verify

# 3. Clean teardown:
make vllm-kind-down
```
