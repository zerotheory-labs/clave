package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/kube"
	"github.com/clave-io/clave/pkg/telemetry"
)

func TestKarpenterDynamicDoNotDisruptTogglesWithKVWarmth(t *testing.T) {
	var activeReqs atomic.Int64
	var kvBytes atomic.Int64
	activeReqs.Store(4)
	kvBytes.Store(48_000_000_000)

	var mu sync.Mutex
	podAnns := map[string]string{"clave.io/metrics-url": "http://127.0.0.1:8000/metrics"}
	setCalls := 0
	removeCalls := 0

	kubeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "127.0.0.1:8000" {
			fmt.Fprintf(w, "lmcache_mp_l1_memory_usage_bytes %d\n", kvBytes.Load())
			fmt.Fprintf(w, "vllm:num_requests_running %d\n", activeReqs.Load())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNodeList{Items: []v1alpha1.CoreNode{{
				Metadata: v1alpha1.ObjectMeta{Name: "gpu-karp-01"},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods":
			mu.Lock()
			annsCopy := make(map[string]string, len(podAnns))
			for k, v := range podAnns {
				annsCopy[k] = v
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePodList{Items: []v1alpha1.CorePod{{
				Metadata: v1alpha1.ObjectMeta{
					Name:        "vllm-karp-0",
					Namespace:   "ai-serving",
					Labels:      map[string]string{"app": "vllm-decode"},
					Annotations: annsCopy,
				},
				Spec:   v1alpha1.CorePodSpec{NodeName: "gpu-karp-01"},
				Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.3.10"},
			}}})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/ai-serving/pods/vllm-karp-0":
			var patch struct {
				Metadata struct {
					Annotations map[string]any `json:"annotations"`
				} `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&patch)
			mu.Lock()
			if val, exists := patch.Metadata.Annotations[v1alpha1.KarpenterDoNotDisruptAnnotation]; exists {
				if val == nil {
					delete(podAnns, v1alpha1.KarpenterDoNotDisruptAnnotation)
					removeCalls++
				} else if s, ok := val.(string); ok {
					podAnns[v1alpha1.KarpenterDoNotDisruptAnnotation] = s
					setCalls++
				}
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"patched": true})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudgetList{Items: []v1alpha1.CacheDisruptionBudget{{
				Metadata: v1alpha1.ObjectMeta{Name: "karp-cdb", Namespace: "ai-serving"},
				Spec: v1alpha1.CacheDisruptionBudgetSpec{
					Selector:  v1alpha1.LabelSelector{MatchLabels: map[string]string{"app": "vllm-decode"}},
					Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverLMCacheVLLM},
					Policy: v1alpha1.DisruptionPolicy{
						MaxColdEvictionData: "4Gi",
						Karpenter: &v1alpha1.KarpenterSpec{
							ManageDoNotDisrupt: true,
							SpotEmergencyDrain: true,
						},
					},
				},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/karp-cdb":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudget{Metadata: v1alpha1.ObjectMeta{Name: "karp-cdb", Namespace: "ai-serving"}})
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/karp-cdb/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			_ = json.NewEncoder(w).Encode(v1alpha1.NodeDrainOperationList{})
		default:
			http.NotFound(w, r)
		}
	})

	hc := handlerClient(kubeHandler)
	kcli := kube.NewClientWithHTTP("http://127.0.0.1:6443", hc)
	mgr := NewManager(kcli, "ai-serving")
	mgr.Scraper = &telemetry.Scraper{HTTP: hc}

	// 1. Pod is hot (48 GB KV + 4 active) -> must set karpenter.sh/do-not-disrupt=true.
	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if podAnns[v1alpha1.KarpenterDoNotDisruptAnnotation] != "true" || setCalls != 1 {
		t.Fatalf("expected karpenter.sh/do-not-disrupt=true to be set once, got val=%q calls=%d", podAnns[v1alpha1.KarpenterDoNotDisruptAnnotation], setCalls)
	}
	mu.Unlock()

	// 2. Pod cools down (0 KV + 0 active) -> must remove karpenter.sh/do-not-disrupt so Karpenter can consolidate.
	activeReqs.Store(0)
	kvBytes.Store(0)
	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if _, stillSet := podAnns[v1alpha1.KarpenterDoNotDisruptAnnotation]; stillSet || removeCalls != 1 {
		t.Fatalf("expected karpenter.sh/do-not-disrupt to be removed when cold, stillSet=%v removeCalls=%d", stillSet, removeCalls)
	}
	mu.Unlock()
}

func TestSpotEmergencyDrainFastPathBypassesQuietPeriodAndTagsPreWarm(t *testing.T) {
	var runningReqs atomic.Int64
	runningReqs.Store(2)

	var mu sync.Mutex
	var ndo *v1alpha1.NodeDrainOperation
	var preWarmUrgency string

	baseHost := "http://" + "127.0.0.1:8000"
	kubeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "127.0.0.1:8000" && r.URL.Path == "/metrics" {
			fmt.Fprintf(w, "vllm:num_requests_running %d\n", runningReqs.Load())
			fmt.Fprintln(w, "vllm:kv_cache_usage_perc 0.60")
			return
		}
		if r.Host == "127.0.0.1:8000" && r.URL.Path == "/prewarm" {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			if u, ok := body["urgency"].(string); ok {
				preWarmUrgency = u
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNodeList{Items: []v1alpha1.CoreNode{{
				Metadata: v1alpha1.ObjectMeta{Name: "gpu-spot-09"},
				Spec: v1alpha1.CoreNodeSpec{
					Taints: []v1alpha1.NodeTaint{{Key: "aws-node-termination-handler/spot-itn", Effect: "NoSchedule"}},
				},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePodList{Items: []v1alpha1.CorePod{{
				Metadata: v1alpha1.ObjectMeta{
					Name:        "vllm-spot-0",
					Namespace:   "ai-serving",
					Labels:      map[string]string{"app": "vllm-decode"},
					Annotations: map[string]string{"clave.io/metrics-url": baseHost + "/metrics"},
				},
				Spec:   v1alpha1.CorePodSpec{NodeName: "gpu-spot-09"},
				Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.4.9"},
			}}})
		case r.Method == http.MethodPatch:
			_ = json.NewEncoder(w).Encode(map[string]any{"patched": true})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudgetList{Items: []v1alpha1.CacheDisruptionBudget{{
				Metadata: v1alpha1.ObjectMeta{Name: "spot-cdb", Namespace: "ai-serving"},
				Spec: v1alpha1.CacheDisruptionBudgetSpec{
					Selector:  v1alpha1.LabelSelector{MatchLabels: map[string]string{"app": "vllm-decode"}},
					Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverVLLM, KVPoolCapacity: "64Gi"},
					Policy: v1alpha1.DisruptionPolicy{
						MaxColdEvictionData: "4Gi",
						Karpenter: &v1alpha1.KarpenterSpec{
							SpotEmergencyDrain: true,
							SpotGraceDuration:  "90s",
						},
						ProgressiveDrain: v1alpha1.ProgressiveDrainSpec{
							PreWarmWebhookURL:  baseHost + "/prewarm",
							SessionQuietPeriod: "30s",
						},
					},
				},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/spot-cdb":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudget{Metadata: v1alpha1.ObjectMeta{Name: "spot-cdb", Namespace: "ai-serving"}})
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/spot-cdb/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			var incoming v1alpha1.NodeDrainOperation
			_ = json.NewDecoder(r.Body).Decode(&incoming)
			mu.Lock()
			ndo = &incoming
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(incoming)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			mu.Lock()
			var items []v1alpha1.NodeDrainOperation
			if ndo != nil {
				items = append(items, *ndo)
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(v1alpha1.NodeDrainOperationList{Items: items})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-spot-cdb-gpu-spot-09":
			mu.Lock()
			op := ndo
			mu.Unlock()
			if op == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(op)
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-spot-cdb-gpu-spot-09/status":
			var incoming v1alpha1.NodeDrainOperation
			_ = json.NewDecoder(r.Body).Decode(&incoming)
			mu.Lock()
			ndo = &incoming
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(incoming)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/ai-serving/events":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	})

	hc := handlerClient(kubeHandler)
	kcli := kube.NewClientWithHTTP("http://127.0.0.1:6443", hc)
	mgr := NewManager(kcli, "ai-serving")
	mgr.Scraper = &telemetry.Scraper{HTTP: hc}

	// Pass 1: Spot interruption detected -> creates NDO with SpotEmergency=true, triggers pre-warm with urgency=spot-emergency, holds while 2 requests run.
	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if ndo == nil || !ndo.Status.SpotEmergency {
		t.Fatalf("expected SpotEmergency=true on NDO, got %+v", ndo)
	}
	if preWarmUrgency != "spot-emergency" {
		t.Fatalf("expected preWarm webhook urgency=spot-emergency, got %q", preWarmUrgency)
	}
	if ndo.Status.EvictionPermitted {
		t.Fatal("must still wait for 2 active requests to finish")
	}
	mu.Unlock()

	// Pass 2: Active requests finish -> SpotEmergency immediately unlocks eviction WITHOUT waiting for 30s SessionQuietPeriod.
	runningReqs.Store(0)
	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if !ndo.Status.EvictionPermitted || ndo.Status.Phase != v1alpha1.NodeDrainEvictionPermitted {
		t.Fatalf("expected immediate EvictionPermitted=true in spot emergency once requests hit 0, got %+v", ndo.Status)
	}
	mu.Unlock()
}
