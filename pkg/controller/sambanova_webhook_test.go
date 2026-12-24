package controller

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/kube"
	"github.com/clave-io/clave/pkg/telemetry"
)

func TestWebhookBlocksConcurrentCoEShardDrainAndFailsFastOnRDUFault(t *testing.T) {
	var eccFaults atomic.Int64
	rduMetricsURL := "http://127.0.0.1:8000/metrics"

	kubeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "127.0.0.1:8000" {
			fmt.Fprintln(w, "sambanova_rdu_hbm_kv_cache_bytes 0")
			fmt.Fprintln(w, "sambanova_rdu_ddr_coe_cache_bytes 0")
			fmt.Fprintln(w, "sambanova_rdu_active_requests 0")
			fmt.Fprintf(w, "sambanova_rdu_uncorrectable_ecc_errors %d\n", eccFaults.Load())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods/sambastack-rdu-1":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePod{
				Metadata: v1alpha1.ObjectMeta{
					Name:        "sambastack-rdu-1",
					Namespace:   "ai-serving",
					Labels:      map[string]string{"app": "sambastack-rdu", "sambanova.ai/coe-shard": "coe-a"},
					Annotations: map[string]string{"clave.io/metrics-url": rduMetricsURL},
				},
				Spec:   v1alpha1.CorePodSpec{NodeName: "sn40l-rack07-n2"},
				Status: v1alpha1.CorePodStatus{Phase: "Running", PodIP: "10.244.2.12"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ai-serving/pods":
			_ = json.NewEncoder(w).Encode(v1alpha1.CorePodList{Items: []v1alpha1.CorePod{
				{
					Metadata: v1alpha1.ObjectMeta{Name: "sambastack-rdu-0", Namespace: "ai-serving", Labels: map[string]string{"app": "sambastack-rdu", "sambanova.ai/coe-shard": "coe-a"}},
					Spec:     v1alpha1.CorePodSpec{NodeName: "sn40l-rack07-n1"},
				},
				{
					Metadata: v1alpha1.ObjectMeta{Name: "sambastack-rdu-1", Namespace: "ai-serving", Labels: map[string]string{"app": "sambastack-rdu", "sambanova.ai/coe-shard": "coe-a"}},
					Spec:     v1alpha1.CorePodSpec{NodeName: "sn40l-rack07-n2"},
				},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/sn40l-rack07-n2":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNode{
				Metadata: v1alpha1.ObjectMeta{Name: "sn40l-rack07-n2", Labels: map[string]string{"sambanova.ai/datascale-rack": "rack-07"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(v1alpha1.CoreNodeList{Items: []v1alpha1.CoreNode{
				{Metadata: v1alpha1.ObjectMeta{Name: "sn40l-rack07-n1", Labels: map[string]string{"sambanova.ai/datascale-rack": "rack-07"}}},
				{Metadata: v1alpha1.ObjectMeta{Name: "sn40l-rack07-n2", Labels: map[string]string{"sambanova.ai/datascale-rack": "rack-07"}}},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/cachedisruptionbudgets":
			_ = json.NewEncoder(w).Encode(v1alpha1.CacheDisruptionBudgetList{Items: []v1alpha1.CacheDisruptionBudget{{
				Metadata: v1alpha1.ObjectMeta{Name: "sn40l-cdb", Namespace: "ai-serving"},
				Spec: v1alpha1.CacheDisruptionBudgetSpec{
					Selector:  v1alpha1.LabelSelector{MatchLabels: map[string]string{"app": "sambastack-rdu"}},
					Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverSambaNovaRDU},
					Policy: v1alpha1.DisruptionPolicy{
						MaxColdEvictionData: "8Gi",
						TopologyGuard: &v1alpha1.TopologyGuardSpec{
							TopologyLabelKey:             "sambanova.ai/datascale-rack",
							CoEShardLabelKey:             "sambanova.ai/coe-shard",
							MaxConcurrentDrainsPerDomain: 1,
							FailFastOnHardwareFault:      true,
						},
					},
				},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/clave.io/v1alpha1/namespaces/ai-serving/nodedrainoperations":
			_ = json.NewEncoder(w).Encode(v1alpha1.NodeDrainOperationList{Items: []v1alpha1.NodeDrainOperation{{
				Metadata: v1alpha1.ObjectMeta{Name: "drain-sn40l-cdb-sn40l-rack07-n1", Namespace: "ai-serving"},
				Spec:     v1alpha1.NodeDrainOperationSpec{NodeName: "sn40l-rack07-n1", BudgetRef: "sn40l-cdb"},
				Status:   v1alpha1.NodeDrainOperationStatus{Phase: v1alpha1.NodeDrainDrainingSessions, EvictionPermitted: false},
			}}})
		default:
			http.NotFound(w, r)
		}
	})

	hc := handlerClient(kubeHandler)
	kcli := kube.NewClientWithHTTP("http://127.0.0.1:6443", hc)
	mgr := NewManager(kcli, "ai-serving")
	mgr.Scraper = &telemetry.Scraper{HTTP: hc}

	revBody, _ := json.Marshal(AdmissionReview{
		APIVersion: "admission.k8s.io/v1",
		Kind:       "AdmissionReview",
		Request:    &AdmissionRequest{UID: "rdu-1", Namespace: "ai-serving", Name: "sambastack-rdu-1"},
	})

	// 1. Even with 0 active requests on sn40l-rack07-n2, eviction is DENIED because sibling node sn40l-rack07-n1 in coe-a is draining.
	rec1 := httptest.NewRecorder()
	mgr.HandleEvictionAdmission(rec1, httptest.NewRequest(http.MethodPost, "/validate-eviction", bytes.NewReader(revBody)))
	var out1 AdmissionReview
	if err := json.NewDecoder(rec1.Body).Decode(&out1); err != nil {
		t.Fatal(err)
	}
	if out1.Response == nil || out1.Response.Allowed || out1.Response.Status == nil || out1.Response.Status.Code != http.StatusTooManyRequests {
		t.Fatalf("expected HTTP 429 denial due to CoE shard concurrency conflict, got %+v", out1.Response)
	}

	// 2. When an uncorrectable RDU ECC fault triggers on sn40l-rack07-n2, fail-fast overrides the topology block and allows eviction.
	eccFaults.Store(1)
	rec2 := httptest.NewRecorder()
	mgr.HandleEvictionAdmission(rec2, httptest.NewRequest(http.MethodPost, "/validate-eviction", bytes.NewReader(revBody)))
	var out2 AdmissionReview
	if err := json.NewDecoder(rec2.Body).Decode(&out2); err != nil {
		t.Fatal(err)
	}
	if out2.Response == nil || !out2.Response.Allowed {
		t.Fatalf("expected ALLOWED eviction when RDU hardware fault fail-fast triggers, got %+v", out2.Response)
	}
}
