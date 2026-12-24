package kube

import (
	"strings"

	"github.com/clave-io/clave/api/v1alpha1"
)

// DetectSpotInterruption inspects a Kubernetes Node for cloud spot/preemptible interruption notices
// (AWS Node Termination Handler, Karpenter interruption queue, GKE Spot termination, or explicit annotation).
func DetectSpotInterruption(node v1alpha1.CoreNode) (isSpot bool, triggerSource string) {
	for _, taint := range node.Spec.Taints {
		if taint.Key == "aws-node-termination-handler/spot-itn" ||
			taint.Key == "aws-node-termination-handler/rebalance-recommendation" ||
			taint.Key == "karpenter.sh/interruption" ||
			strings.HasSuffix(taint.Key, "/gke-spot-termination") {
			return true, "spot-interruption:" + taint.Key
		}
	}

	for _, cond := range node.Status.Conditions {
		if !strings.EqualFold(cond.Status, "True") {
			continue
		}
		if cond.Type == "TerminationNotice" {
			return true, "spot-interruption:condition/TerminationNotice"
		}
		if cond.Type == "DisruptionTarget" {
			r := strings.ToLower(cond.Reason)
			if strings.Contains(r, "spot") || strings.Contains(r, "interrupt") || strings.Contains(r, "preempt") {
				return true, "spot-interruption:DisruptionTarget/" + cond.Reason
			}
		}
	}

	if strings.EqualFold(strings.TrimSpace(node.Metadata.Annotations["clave.io/spot-interruption"]), "true") ||
		node.Metadata.Annotations["aws-node-termination-handler/spot-itn"] != "" {
		return true, "spot-interruption:annotation"
	}

	return false, ""
}

// DetectNodeDisruption inspects a Kubernetes Node for real production drain signals:
//  1. Cloud spot/preemptible interruption notices (2-minute emergency drain fast-path)
//  2. Karpenter v1 consolidation / drift / expiration (karpenter.sh/disrupted taint or DisruptionTarget condition)
//  3. Kubernetes Cluster Autoscaler scale-down (ToBeDeletedByClusterAutoscaler / DeletionCandidateOfClusterAutoscaler taints)
//  4. Explicit operator maintenance annotation (clave.io/drain-requested: "true")
//  5. kubectl cordon / kubectl drain (spec.unschedulable == true)
func DetectNodeDisruption(node v1alpha1.CoreNode) (disrupted bool, triggerSource string) {
	if isSpot, src := DetectSpotInterruption(node); isSpot {
		return true, src
	}

	for _, taint := range node.Spec.Taints {
		switch taint.Key {
		case "karpenter.sh/disrupted", "karpenter.sh/disruption":
			return true, "karpenter:" + taint.Key
		case "ToBeDeletedByClusterAutoscaler", "DeletionCandidateOfClusterAutoscaler":
			return true, "cluster-autoscaler:" + taint.Key
		}
	}

	for _, cond := range node.Status.Conditions {
		if cond.Type == "DisruptionTarget" && strings.EqualFold(cond.Status, "True") {
			if cond.Reason != "" {
				return true, "node-condition:DisruptionTarget/" + cond.Reason
			}
			return true, "node-condition:DisruptionTarget"
		}
	}

	if strings.EqualFold(strings.TrimSpace(node.Metadata.Annotations["clave.io/drain-requested"]), "true") {
		return true, "annotation:clave.io/drain-requested"
	}

	if node.Spec.Unschedulable {
		return true, "node-cordoned:spec.unschedulable"
	}

	return false, ""
}

// MatchLabels returns true if podLabels contains every key=value pair in selector.
func MatchLabels(selector, podLabels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, v := range selector {
		if podLabels[k] != v {
			return false
		}
	}
	return true
}
