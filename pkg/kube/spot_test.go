package kube

import (
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
)

func TestDetectSpotInterruptionSignals(t *testing.T) {
	awsSpot := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "gpu-spot-01"},
		Spec: v1alpha1.CoreNodeSpec{
			Taints: []v1alpha1.NodeTaint{{Key: "aws-node-termination-handler/spot-itn", Effect: "NoSchedule"}},
		},
	}
	if ok, src := DetectSpotInterruption(awsSpot); !ok || src != "spot-interruption:aws-node-termination-handler/spot-itn" {
		t.Fatalf("expected AWS NTH spot interruption, got ok=%v src=%q", ok, src)
	}

	karpSpot := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "gpu-spot-02"},
		Status: v1alpha1.NodeStatus{
			Conditions: []v1alpha1.NodeCondition{{Type: "DisruptionTarget", Status: "True", Reason: "SpotInterruption"}},
		},
	}
	if ok, src := DetectNodeDisruption(karpSpot); !ok || src != "spot-interruption:DisruptionTarget/SpotInterruption" {
		t.Fatalf("expected Karpenter spot interruption prioritized in DetectNodeDisruption, got ok=%v src=%q", ok, src)
	}

	normalCordoned := v1alpha1.CoreNode{
		Metadata: v1alpha1.ObjectMeta{Name: "gpu-ondemand-01"},
		Spec:     v1alpha1.CoreNodeSpec{Unschedulable: true},
	}
	if ok, _ := DetectSpotInterruption(normalCordoned); ok {
		t.Fatal("normal cordoned node must not be flagged as spot interruption")
	}
}
