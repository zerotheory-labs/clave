# Clave (`/ˈklɑːveɪ/`)

**KV-Cache-Aware Disruption Budgets, Topology Guards, and Predictive Node Draining for Kubernetes LLM Inference.**

Clave is an open-source Go Kubernetes controller and `pods/eviction` admission gate that prevents `kubectl drain`, rolling upgrades, Karpenter consolidation, Cluster Autoscaler scale-down, and cloud spot interruptions from triggering cold KV-cache recomputation storms across `vLLM`, `SGLang`, `LMCache`, `SambaNova SN40L / DataScale RDUs`, `Gateway API InferencePool` (`llm-d`), and disaggregated GPU/RDU clusters.

## Why Clave Exists

Kubernetes `PodDisruptionBudget` counts integer pod replicas (`minAvailable`), with zero visibility into how many gigabytes of multi-turn KV context or Composition-of-Experts (CoE) state are pinned in accelerator HBM/DDR or how much inter-pool RDMA/NIXL bandwidth is available. Evicting a warm `vLLM`, `SGLang`, or `SambaNova RDU` pod mid-conversation destroys prefix locality, amplifying prefill recomputation and driving p99 Time-to-First-Token (TTFT) from milliseconds into multi-second stalls.

Clave introduces **`CacheDisruptionBudget` (`cdb`)** — a non-invasive policy resource you drop next to your existing serving pods:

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
    topologyGuard:
      topologyLabelKey: topology.kubernetes.io/rack
      coeShardLabelKey: sambanova.ai/coe-shard
      maxConcurrentDrainsPerDomain: 1
      failFastOnHardwareFault: true
    karpenter:
      manageDoNotDisrupt: true
      spotEmergencyDrain: true
      spotGraceDuration: 90s
    progressiveDrain:
      markPodDrainingLabel: clave.io/draining
      removePodLabelOnDrain: inference.networking.k8s.io/pool-member
      standbyDeploymentRef:
        name: vllm-decode-standby
        minWarmReplicas: 1
      sessionQuietPeriod: 15s
      maxDrainDuration: 10m
      onTimeout: Allow
```

## Key Capabilities

- **`HTTP 429` Eviction Gate (`pods/eviction` `v1` & `v1beta1`):** Intercepts `kubectl drain`, Karpenter, and Cluster Autoscaler evictions, returning standard retryable `HTTP 429 Too Many Requests` while active requests or pinned KV cache exceed budget, and flips to `HTTP 200` once drained.
- **Synchronous Endpoint Isolation:** Immediately patches `clave.io/draining=true` and strips `removePodLabelOnDrain` (e.g., `inference.networking.k8s.io/pool-member`) on drain detection so `InferencePool` routes new traffic away while active streams finish untouched.
- **SambaNova RDU Three-Tier Memory & Topology Guard (`sambanova-rdu`):** Scrapes SN40L HBM + host DDR KV/CoE cache bytes, resident CoE experts, and uncorrectable ECC fault counters; prevents concurrent drains within the same DataScale rack or CoE shard; fails fast (`HTTP 200`) on unrecoverable hardware faults.
- **Dynamic Karpenter `do-not-disrupt` & Spot Emergency Mode:** Automatically sets `karpenter.sh/do-not-disrupt: "true"` on warm pods and removes it when cold so Karpenter consolidates idle nodes without thrashing; detects AWS NTH, Karpenter, and GKE spot interruption notices to tag pre-warm webhooks with `urgency: "spot-emergency"` and bypass passive quiet periods once in-flight requests finish.
- **Production Control Plane:** Native `coordination.k8s.io/v1` Lease HA leader election, mtime-aware X.509 TLS certificate hot-reloading, cluster-wide CRD reconciliation, and post-uncordon `NodeDrainOperation` garbage collection.

## Supported Serving Engines & Upstream Metrics

| Driver | Native OpenMetrics Scraped by Clave |
| :--- | :--- |
| `vllm` | `vllm:kv_cache_usage_perc` (V1), `vllm:gpu_cache_usage_perc` (v0), `vllm:num_requests_running`, `vllm:num_requests_waiting`, `vllm:prefix_cache_hits_total` / `queries_total` |
| `lmcache` | `lmcache_mp_l1_memory_usage_bytes`, `lmcache_mp_lookup_hit_total`, `lmcache_mp_lookup_requested_total` |
| `lmcache-vllm` | Exact `lmcache_mp_l1_memory_usage_bytes` paired with `vllm:num_requests_running` & `vllm:num_requests_waiting` |
| `sglang` | `sglang:token_usage`, `sglang:kv_used_tokens`, `sglang:kv_evictable_tokens`, `sglang:max_total_num_tokens`, `sglang:num_running_reqs`, `sglang:num_queue_reqs` |
| `sambanova-rdu` | `sambanova_rdu_hbm_kv_cache_bytes`, `sambanova_rdu_ddr_coe_cache_bytes`, `sambanova_rdu_coe_resident_experts`, `sambanova_rdu_active_requests`, `sambanova_rdu_queued_requests`, `sambanova_rdu_uncorrectable_ecc_errors` |
| `custom` | Arbitrary OpenMetrics gauge names and byte multipliers via `spec.telemetry.customMetrics` |

## Quickstart

### 1. Build, Vet & Run Race-Enabled Unit Tests

```bash
make vet
make test
make build
```

### 2. Inspect Any Live Inference Endpoint from the CLI

```bash
./bin/clave inspect-metrics --driver lmcache-vllm --url http://127.0.0.1:8000/metrics --kv-capacity 64Gi
./bin/clave init-cdb --name decode-pool-cdb --app-label vllm-decode --driver lmcache-vllm > cdb.yaml
```

### 3. Install via Helm into Any Kubernetes Cluster

```bash
helm install clave ./charts/clave --namespace clave-system --create-namespace
kubectl apply -f config/samples/vllm-lmcache-cdb.yaml
# Or for SambaNova SN40L DataScale RDUs:
kubectl apply -f examples/sambanova-rdu-cdb.yaml
```

### 4. Run Against Real CPU-Mode `vLLM` + Gateway API `InferencePool` v1 on Kind

Verified live on a 3-node `kind` cluster running `vLLM v0.35.0` (`SmolLM2-135M-Instruct`) and a 2-replica HA `clave-controller` (3 consecutive `HTTP 429` holds during `kubectl drain`, zero truncated completions, `7/7` gateway health probes OK, HA Lease failover, and post-uncordon NDO cleanup):

```bash
make vllm-kind-up
make vllm-kind-verify
make vllm-kind-down
```

### 5. Run the Disaggregated Scale-Across E2E Harness (`test/e2e/`)

```bash
make e2e-local
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for full CRD specifications, SambaNova RDU / topology guards, Karpenter & Spot Emergency drain mechanics, and break-glass operations.
