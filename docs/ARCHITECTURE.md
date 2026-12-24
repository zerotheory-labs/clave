# Clave Technical Architecture (`clave.io/v1alpha1`)

**Clave** (`/ˈklɑːveɪ/`) is an open-source Go Kubernetes disruption and lifecycle controller for stateful LLM inference. It introduces **`CacheDisruptionBudget` (`cdb`)** — a KV-cache-aware companion to `PodDisruptionBudget` that protects `vLLM`, `SGLang`, `LMCache`, `SambaNova SN40L / DataScale RDUs`, `Gateway API InferencePool` (`llm-d`), and disaggregated GPU/RDU clusters during node drains, rolling upgrades, Karpenter consolidation, and cloud spot interruptions.

## 1. Motivation: The Upstream State-Blindness Gap

Modern Kubernetes LLM serving stacks route requests based on prefix-cache locality (`Gateway API Inference Extension InferencePool` v1 and `llm-d-router`), tier gigabytes to terabytes of attention and Composition-of-Experts (CoE) state across SRAM, HBM, host DDR, and RDMA/NIXL, and disaggregate prefill from decode across hardware pools. However, **cluster lifecycle operations remain completely state-blind**:

- **`PodDisruptionBudget` (PDB)** evaluates only integer replica counts (`minAvailable` / `maxUnavailable`). Evicting a `vLLM`, `SGLang`, or `SambaNova RDU` pod holding warm multi-turn KV context or CoE checkpoints destroys locality, triggering cold prefill storms and multi-second Time-to-First-Token (TTFT) spikes across remaining replicas.
- **Pod Finalizers Fire Too Late:** Once `DELETE` sets `metadata.deletionTimestamp` on a Pod, Kubernetes marks endpoints `terminating` in `EndpointSlices` and sends `SIGTERM`, breaking active sessions before a controller can isolate or pre-warm state.
- **Autoscalers & Cloud Spot Notices Speak Kubernetes Signals Only:** Upstream serving engines expose rich OpenMetrics gauges, while `kubectl drain`, `Karpenter`, `Cluster Autoscaler`, and Node Termination Handler communicate via `pods/eviction` (`v1`/`v1beta1`), `karpenter.sh/do-not-disrupt` annotations, and Node taints/conditions.

Clave bridges those two planes without wrapping or replacing your model server.

## 2. System Architecture

```mermaid
flowchart TB
  Actors["kubectl drain / Karpenter / Spot NTH / CA"] -->|"1. Node unschedulable, disruption, or spot taint"| API["Kubernetes API Server"]
  Actors -->|"2. CREATE pods/eviction (v1 / v1beta1)"| API

  API -->|"ValidatingWebhookConfiguration (429 hold / 200 ok)"| Webhook["clave-controller: Eviction Admission Webhook"]
  API -->|"Watch Nodes, Pods, CDBs, NDOs + Lease HA"| Reconciler["clave-controller: CDB & NodeDrain Reconciler"]

  Webhook -->|"Synchronous label isolation + NDO trigger"| Reconciler
  Reconciler -->|"3. Scrape /metrics (OpenMetrics 0.0.4)"| Pods["Serving Pods (vLLM / SGLang / LMCache / SambaNova RDU)"]
  Reconciler -->|"4a. Toggle karpenter.sh/do-not-disrupt + draining label"| Pool["Gateway API InferencePool v1 / Karpenter"]
  Reconciler -->|"4b. Scale standby Deployment or invoke pre-warm hook"| Standby["Warm Standby Replicas / DDR & L2 Cache"]
```

### Production Control Plane Design

- **HA Leader Election (`pkg/kube/lease.go`):** Native `coordination.k8s.io/v1` `Lease` election (`--leader-elect=true`, `15s` duration / `5s` renew) so a multi-replica `clave-controller` survives drains of its own host node without losing webhook or reconciliation coverage.
- **Dynamic TLS Hot-Reload (`cmd/clave-controller/tlsreload.go`):** Watches TLS Secret mount mtime via `GetCertificate` so `cert-manager` rotations never require controller restarts.
- **Cluster-Wide Watching & NDO Garbage Collection (`pkg/controller/manager.go`):** `--watch-namespace=""` watches all namespaces cluster-wide, tracks `resourceVersion` with `410 Gone` recovery on Node watches, and automatically garbage-collects completed `NodeDrainOperation` objects once a drained node is uncordoned or replaced.
- **Strict Repository Boundaries:** Production binaries (`api/`, `pkg/`, `cmd/clave-controller`, `cmd/clave`, `charts/clave`, `config/`) contain zero simulator imports. Real CPU-mode `vLLM` Kind verification lives in `deploy/real-vllm/`; synthetic scale-across wire-physics testing lives in `test/e2e/`.

## 3. Custom Resource Definitions (`clave.io/v1alpha1`)

### 3.1 `CacheDisruptionBudget` (`cdb`)

Drops alongside any existing `Deployment`, `StatefulSet`, `LeaderWorkerSet`, `KServe LLMInferenceService`, or `InferencePool`:

```yaml
apiVersion: clave.io/v1alpha1
kind: CacheDisruptionBudget
metadata:
  name: sn40l-coe-enterprise-cdb
  namespace: ai-serving
spec:
  selector:
    matchLabels:
      app: sambastack-rdu-decode
  inferencePoolRef:
    apiGroup: inference.networking.k8s.io
    kind: InferencePool
    name: sn40l-coe-pool
  telemetry:
    driver: sambanova-rdu         # vllm | lmcache | lmcache-vllm | sglang | sambanova-rdu | custom
    port: 9100
    path: /metrics
    kvPoolCapacity: 1536Gi
  policy:
    maxColdEvictionData: 8Gi
    availableLinkBandwidthGbps: 400
    maxTransferBudget: 500ms
    topologyGuard:
      topologyLabelKey: sambanova.ai/datascale-rack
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
      preWarmWebhookURL: http://sambastack-prewarmer.ai-serving.svc.cluster.local:8080/v1/prestage-ddr
      sessionQuietPeriod: 20s
      maxDrainDuration: 10m
      onTimeout: Allow            # Allow (fail-open after timeout) | Hold (strict SLO protection)
```

### 3.2 Rack / CoE Topology Guard & Hardware Fault Fail-Fast (`policy.topologyGuard`)

- **Rack & CoE Shard Concurrency Limits (`EvaluateTopologyConflict`):** Prevents Kubernetes from draining two sibling DataScale/GPU nodes in the same `topologyLabelKey` (e.g., `sambanova.ai/datascale-rack`) or sharing the same `coeShardLabelKey` (e.g., `sambanova.ai/coe-shard`) when active drains in that domain reach `maxConcurrentDrainsPerDomain` (default `1`).
- **Hardware Fault Fail-Fast (`failFastOnHardwareFault: true`):** If scraped telemetry reports unrecoverable RDU/GPU ECC or hardware faults (`HardwareFaults > 0`), Clave overrides `429` holds and topology locks to return `HTTP 200` immediately so unhealthy hardware is evicted without delay.
- **Operator Break-Glass:** Setting `clave.io/force-evict: "true"` on either the Pod or Node immediately bypasses disruption holds and is audited in controller metrics (`clave_webhook_evictions_breakglass_total`).

### 3.3 Dynamic Karpenter `do-not-disrupt` & Spot Emergency Drain (`policy.karpenter`)

- **Dynamic `karpenter.sh/do-not-disrupt` (`manageDoNotDisrupt: true`):** During each reconciliation pass, Clave patches `karpenter.sh/do-not-disrupt: "true"` onto pods whose live active requests or pinned KV cache exceed budget, and strips the annotation once the pod goes cold (or if its node receives a spot interruption notice) so Karpenter consolidates idle GPU/RDU nodes cleanly without admission thrashing.
- **Spot Emergency Drain Fast-Path (`spotEmergencyDrain: true`):** `DetectSpotInterruption` prioritizes AWS Node Termination Handler taints (`aws-node-termination-handler/spot-itn`, `rebalance-recommendation`), Karpenter interruption taints/conditions (`karpenter.sh/interruption`, `DisruptionTarget` with `Spot`/`Interruption`/`Preempt`), GKE Spot termination taints (`*/gke-spot-termination`), and `TerminationNotice` conditions. When triggered:
  1. Marks `NodeDrainOperation.status.spotEmergency = true`.
  2. Tags `preWarmWebhookURL` payloads with `"urgency": "spot-emergency"` alongside `hbmKVBytes`, `ddrCacheBytes`, and `residentExperts`.
  3. Caps drain hold time to `spotGraceDuration` (default `90s`, leaving buffer inside a 2-minute spot window) and bypasses passive `sessionQuietPeriod` as soon as active requests hit `0`.

### 3.4 `NodeDrainOperation` (`ndo`) Progressive Lifecycle

When a drain is triggered via the admission webhook or Node watch, `clave-controller` advances a `NodeDrainOperation` through five phases:

1. **`Detected`:** Evaluates live pod OpenMetrics (`PinnedKVBytes`, `ActiveRequests`, `QueuedRequests`, `HardwareFaults`). Immediate eviction is permitted if within budget or failing fast on hardware fault.
2. **`IsolatingEndpoints`:** Patches matched pods on the draining node to add `clave.io/draining: "true"` and remove `removePodLabelOnDrain` (also executed synchronously inside `HandleEvictionAdmission` when the webhook creates the NDO, eliminating label-isolation lag).
3. **`PreWarmingStandby`:** Scales any referenced `standbyDeploymentRef` to `minWarmReplicas` and invokes `preWarmWebhookURL` with live KV/HBM/DDR/CoE and urgency metadata.
4. **`DrainingSessions`:** Polls pod OpenMetrics until `ActiveRequests == 0` and `QueuedRequests == 0`. For voluntary drains on engines with passive LRU prefix caching (`vLLM`, `SGLang`), enforces `sessionQuietPeriod` (default `15s`) before unlocking; in `spotEmergency` mode, unlocks immediately once active requests hit `0`.
5. **`EvictionPermitted`:** Marks `.status.evictionPermitted = true` and emits a `CacheDrainComplete` Event. `kubectl drain` succeeds cleanly on its next retry, and uncordoning or replacing the node garbage-collects the completed NDO.

## 4. Upstream OpenMetrics Drivers (`pkg/telemetry`)

| Driver Name | Upstream Metrics Scraped | KV / Cache Byte Calculation | In-Flight & Fault Signals |
| :--- | :--- | :--- | :--- |
| **`vllm`** | `vllm:kv_cache_usage_perc` (V1) & `vllm:gpu_cache_usage_perc` (v0), `vllm:num_requests_running`, `vllm:num_requests_waiting`, `vllm:prefix_cache_hits_total` / `queries_total` | `usage_ratio * spec.telemetry.kvPoolCapacity` | `running + waiting` |
| **`lmcache`** | `lmcache_mp_l1_memory_usage_bytes`, `lmcache_mp_lookup_hit_total`, `lmcache_mp_lookup_requested_total` | Exact `lmcache_mp_l1_memory_usage_bytes` | `0` (use `lmcache-vllm` when co-located with vLLM) |
| **`lmcache-vllm`** | Both `lmcache_mp_*` and `vllm:*` on same pod or sidecar | Prefers `lmcache_mp_l1_memory_usage_bytes`; falls back to `vllm:kv_cache_usage_perc * kvPoolCapacity` | `vllm:num_requests_running + waiting` |
| **`sglang`** | `sglang:token_usage`, `sglang:kv_used_tokens`, `sglang:kv_evictable_tokens`, `sglang:max_total_num_tokens`, `sglang:num_running_reqs`, `sglang:num_queue_reqs` | `((kv_used + kv_evictable) / max_tokens) * kvPoolCapacity` | `num_running_reqs + num_queue_reqs` |
| **`sambanova-rdu`** | `sambanova_rdu_hbm_kv_cache_bytes`, `sambanova_rdu_ddr_coe_cache_bytes`, `sambanova_rdu_coe_resident_experts`, `sambanova_rdu_active_requests`, `sambanova_rdu_queued_requests`, `sambanova_rdu_uncorrectable_ecc_errors` | `HBMKVBytes + DDRCacheBytes` (falls back to `hbm_kv_utilization * kvPoolCapacity`) | `active + queued`, `ResidentExperts`, `HardwareFaults` |
| **`custom`** | User-configured gauge names in `spec.telemetry.customMetrics` | `kvBytesGauge * byteMultiplier` or `kvRatioGauge * kvPoolCapacity` | `activeRequestsGauge + queuedRequestsGauge` |

## 5. Running Against Real CPU-Mode `vLLM` + `InferencePool` v1 on Kind

`deploy/real-vllm/` runs unmodified upstream `vLLM` (`vllm/vllm-openai-cpu:latest-arm64` on Apple Silicon or `latest` on `x86_64`) behind `InferencePool` (`inference.networking.k8s.io/v1`) and a 2-replica HA `clave-controller`:

```bash
make vllm-kind-up
make vllm-kind-verify
make vllm-kind-down
```
