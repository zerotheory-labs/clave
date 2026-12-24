package disruption

import (
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/telemetry"
)

func TestEvaluatePodEvictionBlocksHeavyKVCacheAndAllowsAfterDrain(t *testing.T) {
	cdb := v1alpha1.CacheDisruptionBudget{
		Metadata: v1alpha1.ObjectMeta{Name: "kimi-cdb"},
		Spec: v1alpha1.CacheDisruptionBudgetSpec{
			Policy: v1alpha1.DisruptionPolicy{
				MaxColdEvictionData:        "4Gi",
				AvailableLinkBandwidthGbps: 100,
				MaxTransferBudget:          "250ms",
				FiberDistanceKm:            100,
			},
		},
	}

	// Case 1: 60 GB pinned KV cache + 12 active sessions -> DENIED.
	v1 := EvaluatePodEviction(cdb, nil, nil, telemetry.PodSnapshot{
		PinnedKVBytes:  60_000_000_000,
		ActiveRequests: 12,
	}, nil)
	if v1.Allowed {
		t.Fatalf("expected eviction to be denied with 12 active requests and 60 GB KV")
	}

	// Case 2: 0 active requests, but still 60 GB unmigrated KV cache (takes 4.80s > 250ms budget) -> DENIED.
	v2 := EvaluatePodEviction(cdb, nil, nil, telemetry.PodSnapshot{
		PinnedKVBytes:  60_000_000_000,
		ActiveRequests: 0,
	}, nil)
	if v2.Allowed {
		t.Fatalf("expected eviction to be denied when 60 GB exceeds 250ms / 3.11 GB wire budget")
	}

	// Case 3: Emergency break-glass annotation overrides hold -> ALLOWED + audited.
	v3 := EvaluatePodEviction(cdb, map[string]string{v1alpha1.BreakGlassAnnotation: "true"}, nil, telemetry.PodSnapshot{
		PinnedKVBytes:  60_000_000_000,
		ActiveRequests: 12,
	}, nil)
	if !v3.Allowed || !v3.BreakGlassUsed {
		t.Fatalf("expected break-glass override to allow eviction, got %+v", v3)
	}

	// Case 4: NodeDrainOperation reached EvictionPermitted -> ALLOWED.
	ndo := &v1alpha1.NodeDrainOperation{
		Metadata: v1alpha1.ObjectMeta{Name: "drain-worker-07"},
		Status:   v1alpha1.NodeDrainOperationStatus{EvictionPermitted: true},
	}
	v4 := EvaluatePodEviction(cdb, nil, nil, telemetry.PodSnapshot{PinnedKVBytes: 0, ActiveRequests: 0}, ndo)
	if !v4.Allowed {
		t.Fatalf("expected allowed eviction after NodeDrainOperation completion: %+v", v4)
	}
}

func TestSambaNovaHardwareFaultFailFastAndTopologyConflict(t *testing.T) {
	cdb := v1alpha1.CacheDisruptionBudget{
		Metadata: v1alpha1.ObjectMeta{Name: "sn40l-coe-cdb", Namespace: "ai-serving"},
		Spec: v1alpha1.CacheDisruptionBudgetSpec{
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
	}

	// Unrecoverable ECC error on an RDU must bypass 429 hold and allow immediate eviction.
	faultVerdict := EvaluatePodEviction(cdb, nil, nil, telemetry.PodSnapshot{
		PinnedKVBytes:   500 * 1024 * 1024 * 1024,
		ActiveRequests:  14,
		ResidentExperts: 24,
		HardwareFaults:  1,
	}, nil)
	if !faultVerdict.Allowed || !faultVerdict.HardwareFaultFailFast {
		t.Fatalf("expected hardware fault fail-fast to allow eviction, got %+v", faultVerdict)
	}

	// Concurrent drain on a sibling node sharing the same CoE shard must be blocked.
	targetPod := v1alpha1.CorePod{
		Metadata: v1alpha1.ObjectMeta{
			Name:   "sambastack-rdu-1",
			Labels: map[string]string{"sambanova.ai/coe-shard": "enterprise-coe-a"},
		},
		Spec: v1alpha1.CorePodSpec{NodeName: "sn40l-rack07-n2"},
	}
	targetNode := &v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{
			Name:   "sn40l-rack07-n2",
			Labels: map[string]string{"sambanova.ai/datascale-rack": "rack-07"},
		},
	}
	allPods := []v1alpha1.CorePod{
		targetPod,
		{
			Metadata: v1alpha1.ObjectMeta{
				Name:   "sambastack-rdu-0",
				Labels: map[string]string{"sambanova.ai/coe-shard": "enterprise-coe-a"},
			},
			Spec: v1alpha1.CorePodSpec{NodeName: "sn40l-rack07-n1"},
		},
	}
	nodeMap := map[string]v1alpha1.CoreNode{
		"sn40l-rack07-n1": {Metadata: v1alpha1.ObjectMeta{Name: "sn40l-rack07-n1", Labels: map[string]string{"sambanova.ai/datascale-rack": "rack-07"}}},
		"sn40l-rack07-n2": *targetNode,
	}
	activeNDOs := []v1alpha1.NodeDrainOperation{{
		Metadata: v1alpha1.ObjectMeta{Name: "drain-sn40l-coe-cdb-sn40l-rack07-n1"},
		Spec:     v1alpha1.NodeDrainOperationSpec{NodeName: "sn40l-rack07-n1", BudgetRef: "sn40l-coe-cdb"},
		Status:   v1alpha1.NodeDrainOperationStatus{Phase: v1alpha1.NodeDrainDrainingSessions, EvictionPermitted: false},
	}}

	blocked, reason := EvaluateTopologyConflict(cdb, targetPod, targetNode, allPods, nodeMap, activeNDOs)
	if !blocked {
		t.Fatal("expected concurrent drain in the same CoE shard / rack to be blocked")
	}
	if reason == "" {
		t.Fatal("expected descriptive conflict reason")
	}
}
