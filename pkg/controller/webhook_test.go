package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/kube"
	"github.com/clave-io/clave/pkg/telemetry"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func handlerClient(h http.Handler) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}
}

func TestWebhookBlocksLiveVLLMPodAndIsolatesInSinglePass(t *testing.T) {
	vllmMetricsURL := "http://127.0.0.1:8000/metrics"
	vllmHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, `lmcache_mp_l1_memory_usage_bytes 4.8e+10`)
		fmt.Fprintln(w, `vllm:num_requests_running{model_name="kimi-k3"} 6`)
	})

	var mu sync.Mutex
	var createdNDO *v1alpha1.NodeDrainOperation
	patchedDrainingLabel := false
	var triggered atomic.Bool

	kubeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "127.0.0.1:8000" {
			vllmHandler.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods/vllm-decode-0":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePod{
				Metadata: v1alpha1.ObjectMeta{
					Name:        "vllm-decode-0",
					Namespace:   "ai-serving",
					Labels:      map[string]string{"app": "vllm-decode"},
					Annotations: map[string]string{"clave.io/metrics-url": vllmMetricsURL},
				},
				Spec:   v1alpha1.CorePodSpec{NodeName: "gpu-worker-07"},
				Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.1.15"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePodList{
				Items: []v1alpha1.CorePod{{
					Metadata: v1alpha1.ObjectMeta{
						Name:        "vllm-decode-0",
						Namespace:   "ai-serving",
						Labels:      map[string]string{"app": "vllm-decode"},
						Annotations: map[string]string{"clave.io/metrics-url": vllmMetricsURL},
					},
					Spec:   v1alpha1.CorePodSpec{NodeName: "gpu-worker-07"},
					Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.1.15"},
				}},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/ai-serving/pods/vllm-decode-0":
			mu.Lock()
			patchedDrainingLabel = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "patched"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNodeList{
				Items: []v1alpha1.CoreNode{{
					Metadata: v1alpha1.ObjectMeta{Name: "gpu-worker-07"},
					Spec:     v1alpha1.CoreNodeSpec{Taints: []v1alpha1.NodeTaint{{Key: "karpenter.sh/disrupted"}}},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/gpu-worker-07":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNode{Metadata: v1alpha1.ObjectMeta{Name: "gpu-worker-07"}})
		case r.Method == http.MethodGet && (r.URL.Path == "/apis/clave.io/v1alpha1/cachedisruptionbudgets" ||
			r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets"):
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudgetList{
				Items: []v1alpha1.CacheDisruptionBudget{{
					Metadata: v1alpha1.ObjectMeta{Name: "decode-cdb", Namespace: "ai-serving"},
					Spec: v1alpha1.CacheDisruptionBudgetSpec{
						Selector:  v1alpha1.LabelSelector{MatchLabels: map[string]string{"app": "vllm-decode"}},
						Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverLMCacheVLLM},
						Policy:    v1alpha1.DisruptionPolicy{MaxColdEvictionData: "4Gi"},
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/decode-cdb":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudget{
				Metadata: v1alpha1.ObjectMeta{Name: "decode-cdb", Namespace: "ai-serving", ResourceVersion: "1"},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/decode-cdb/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			var op v1alpha1.NodeDrainOperation
			_ = json.NewDecoder(r.Body).Decode(&op)
			op.Metadata.ResourceVersion = "1"
			mu.Lock()
			createdNDO = &op
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(op)
		case r.Method == http.MethodGet && (r.URL.Path == "/apis/clave.io/v1alpha1/nodedrainoperations" ||
			r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations"):
			mu.Lock()
			var items []v1alpha1.NodeDrainOperation
			if createdNDO != nil {
				items = append(items, *createdNDO)
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(v1alpha1.NodeDrainOperationList{Items: items})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-decode-cdb-gpu-worker-07":
			mu.Lock()
			op := createdNDO
			mu.Unlock()
			if op == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(op)
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-decode-cdb-gpu-worker-07/status":
			var incoming v1alpha1.NodeDrainOperation
			_ = json.NewDecoder(r.Body).Decode(&incoming)
			mu.Lock()
			createdNDO = &incoming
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
	// WatchNamespace == "" exercises cluster-wide CDB/NDO discovery
	mgr := NewManager(kcli, "")
	mgr.Scraper = &telemetry.Scraper{HTTP: hc}
	mgr.OnTrigger = func() { triggered.Store(true) }

	revBody, _ := json.Marshal(AdmissionReview{
		APIVersion: "admission.k8s.io/v1",
		Kind:       "AdmissionReview",
		Request:    &AdmissionRequest{UID: "req-1", Namespace: "ai-serving", Name: "vllm-decode-0"},
	})
	rec := httptest.NewRecorder()
	mgr.HandleEvictionAdmission(rec, httptest.NewRequest(http.MethodPost, "/validate-eviction", bytes.NewReader(revBody)))

	var out AdmissionReview
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.Response == nil || out.Response.Allowed {
		t.Fatalf("expected eviction to be DENIED by CacheDisruptionBudget, got %+v", out.Response)
	}
	if !triggered.Load() {
		t.Fatal("expected HandleEvictionAdmission to invoke OnTrigger immediately")
	}

	// Single ReconcileOnce pass must immediately isolate pod labels and reach DrainingSessions
	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	gotPatch := patchedDrainingLabel
	gotNDO := createdNDO
	mu.Unlock()
	if gotNDO == nil {
		t.Fatal("expected NodeDrainOperation to be created automatically")
	}
	if !gotPatch {
		t.Fatal("expected pod to be patched with clave.io/draining=true in single ReconcileOnce pass")
	}
	if gotNDO.Status.Phase != v1alpha1.NodeDrainDrainingSessions {
		t.Fatalf("expected single-pass progression to DrainingSessions, got %s", gotNDO.Status.Phase)
	}
}

func TestVLLMPassivePrefixCacheUnlocksAfterSessionQuietPeriod(t *testing.T) {
	var runningReqs atomic.Int64
	runningReqs.Store(2)
	vllmMetricsURL := "http://127.0.0.1:8000/metrics"

	var mu sync.Mutex
	ndo := &v1alpha1.NodeDrainOperation{
		Metadata: v1alpha1.ObjectMeta{Name: "drain-vllm-cdb-worker-a", Namespace: "ai-serving", ResourceVersion: "1"},
		Spec:     v1alpha1.NodeDrainOperationSpec{NodeName: "worker-a", BudgetRef: "vllm-cdb", TriggerSource: "node-cordoned:spec.unschedulable"},
	}

	kubeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "127.0.0.1:8000" {
			fmt.Fprintf(w, "vllm:num_requests_running %d\n", runningReqs.Load())
			fmt.Fprintln(w, "vllm:kv_cache_usage_perc 0.40")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNodeList{Items: []v1alpha1.CoreNode{{
				Metadata: v1alpha1.ObjectMeta{Name: "worker-a"},
				Spec:     v1alpha1.CoreNodeSpec{Unschedulable: true},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePodList{Items: []v1alpha1.CorePod{{
				Metadata: v1alpha1.ObjectMeta{
					Name:        "vllm-decode-a",
					Namespace:   "ai-serving",
					Labels:      map[string]string{"app": "vllm-decode", "inference.networking.k8s.io/pool-member": "active"},
					Annotations: map[string]string{"clave.io/metrics-url": vllmMetricsURL},
				},
				Spec:   v1alpha1.CorePodSpec{NodeName: "worker-a"},
				Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.1.20"},
			}}})
		case r.Method == http.MethodPatch:
			_ = json.NewEncoder(w).Encode(map[string]any{"patched": true})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudgetList{Items: []v1alpha1.CacheDisruptionBudget{{
				Metadata: v1alpha1.ObjectMeta{Name: "vllm-cdb", Namespace: "ai-serving"},
				Spec: v1alpha1.CacheDisruptionBudgetSpec{
					Selector:  v1alpha1.LabelSelector{MatchLabels: map[string]string{"app": "vllm-decode"}},
					Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverVLLM, KVPoolCapacity: "1Gi"},
					Policy: v1alpha1.DisruptionPolicy{
						MaxColdEvictionData: "16Mi",
						ProgressiveDrain: v1alpha1.ProgressiveDrainSpec{
							RemovePodLabelOnDrain: "inference.networking.k8s.io/pool-member",
							SessionQuietPeriod:    "60ms",
						},
					},
				},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/vllm-cdb":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudget{Metadata: v1alpha1.ObjectMeta{Name: "vllm-cdb", Namespace: "ai-serving"}})
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets/vllm-cdb/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			mu.Lock()
			cp := *ndo
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(v1alpha1.NodeDrainOperationList{Items: []v1alpha1.NodeDrainOperation{cp}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-vllm-cdb-worker-a":
			mu.Lock()
			cp := *ndo
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(cp)
		case r.Method == http.MethodPut && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations/drain-vllm-cdb-worker-a/status":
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

	if err := mgr.ReconcileOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if ndo.Status.EvictionPermitted {
		t.Fatal("must NOT permit eviction while vllm:num_requests_running == 2")
	}
	mu.Unlock()

	runningReqs.Store(0)
	_ = mgr.ReconcileOnce(context.Background())
	time.Sleep(80 * time.Millisecond)
	_ = mgr.ReconcileOnce(context.Background())

	mu.Lock()
	permitted := ndo.Status.EvictionPermitted
	phase := ndo.Status.Phase
	mu.Unlock()
	if !permitted || phase != v1alpha1.NodeDrainEvictionPermitted {
		t.Fatalf("expected EvictionPermitted=true after sessionQuietPeriod, got permitted=%v phase=%s", permitted, phase)
	}
}
