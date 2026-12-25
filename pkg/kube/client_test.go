package kube

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func testClient(h http.Handler) *Client {
	hc := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}
	return NewClientWithHTTP("http://127.0.0.1:6443", hc)
}

func TestDetectNodeDisruptionSignals(t *testing.T) {
	healthy := v1alpha1.CoreNode{Metadata: v1alpha1.ObjectMeta{Name: "gpu-node-01"}}
	if ok, _ := DetectNodeDisruption(healthy); ok {
		t.Fatal("expected healthy node not to be flagged disrupted")
	}

	karpNode := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "rdu-node-07"},
		Spec: v1alpha1.CoreNodeSpec{
			Taints: []v1alpha1.NodeTaint{{Key: "karpenter.sh/disrupted", Effect: "NoSchedule"}},
		},
	}
	if ok, src := DetectNodeDisruption(karpNode); !ok || src != "karpenter:karpenter.sh/disrupted" {
		t.Fatalf("expected Karpenter disruption detection, got ok=%v src=%q", ok, src)
	}

	caNode := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "rdu-node-08"},
		Spec: v1alpha1.CoreNodeSpec{
			Taints: []v1alpha1.NodeTaint{{Key: "ToBeDeletedByClusterAutoscaler", Effect: "NoSchedule"}},
		},
	}
	if ok, src := DetectNodeDisruption(caNode); !ok || src != "cluster-autoscaler:ToBeDeletedByClusterAutoscaler" {
		t.Fatalf("expected Cluster Autoscaler detection, got ok=%v src=%q", ok, src)
	}

	cordoned := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "rdu-node-09"},
		Spec:     v1alpha1.CoreNodeSpec{Unschedulable: true},
	}
	if ok, src := DetectNodeDisruption(cordoned); !ok || src != "node-cordoned:spec.unschedulable" {
		t.Fatalf("expected unschedulable cordon detection, got ok=%v src=%q", ok, src)
	}
}

func TestLeaseElectorAcquireStandbyAndFailover(t *testing.T) {
	var mu sync.Mutex
	var stored *Lease

	cli := testClient(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/clave-system/leases/clave-controller-leader":
			if stored == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodPost && r.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/clave-system/leases":
			var incoming Lease
			_ = json.NewDecoder(r.Body).Decode(&incoming)
			stored = &incoming
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodPut && r.URL.Path == "/apis/coordination.k8s.io/v1/namespaces/clave-system/leases/clave-controller-leader":
			var incoming Lease
			_ = json.NewDecoder(r.Body).Decode(&incoming)
			stored = &incoming
			_ = json.NewEncoder(w).Encode(stored)
		default:
			http.NotFound(w, r)
		}
	}))

	podA := NewLeaseElector(cli, "clave-system", "clave-controller-leader", "pod-a")
	podB := NewLeaseElector(cli, "clave-system", "clave-controller-leader", "pod-b")
	t0 := time.Date(2026, 12, 19, 23, 0, 0, 0, time.UTC)

	ok, err := podA.TryAcquireOrRenew(context.Background(), t0)
	if err != nil || !ok || !podA.IsLeader() {
		t.Fatalf("expected pod-a to acquire empty lease, ok=%v err=%v", ok, err)
	}

	// pod-b tries 3s later while pod-a holds valid 15s lease -> must remain standby
	ok, err = podB.TryAcquireOrRenew(context.Background(), t0.Add(3*time.Second))
	if err != nil || ok || podB.IsLeader() {
		t.Fatalf("expected pod-b to remain standby while pod-a lease is valid, ok=%v err=%v", ok, err)
	}

	// 20s later without pod-a renewal -> pod-b takes over leadership cleanly
	ok, err = podB.TryAcquireOrRenew(context.Background(), t0.Add(20*time.Second))
	if err != nil || !ok || !podB.IsLeader() {
		t.Fatalf("expected pod-b to take over expired lease, ok=%v err=%v", ok, err)
	}

	// Voluntary SIGTERM release by pod-b lets pod-a acquire immediately (1s later, without waiting 15s TTL)
	if err := podB.Release(context.Background()); err != nil {
		t.Fatalf("expected pod-b Release to succeed, got %v", err)
	}
	if podB.IsLeader() {
		t.Fatal("expected pod-b IsLeader() == false after Release")
	}
	ok, err = podA.TryAcquireOrRenew(context.Background(), t0.Add(21*time.Second))
	if err != nil || !ok || !podA.IsLeader() {
		t.Fatalf("expected pod-a to acquire immediately after pod-b Release, ok=%v err=%v", ok, err)
	}
}
