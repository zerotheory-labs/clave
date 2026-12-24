package disruption

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/telemetry"
)

const fiberRTTMillisPerKm = 0.01

// Verdict describes whether evicting a pod/node is safe under its CacheDisruptionBudget.
type Verdict struct {
	Allowed                  bool
	BreakGlassUsed           bool
	HardwareFaultFailFast    bool
	PinnedKVBytes            int64
	MaxAllowedBytes          int64
	ActiveRequests           int
	QueuedRequests           int
	ResidentExperts          int
	ProjectedTransferSeconds float64
	TransferBudgetSeconds    float64
	Reason                   string
}

// ParseQuantityBytes parses Kubernetes resource quantity strings ("64Gi", "500Mi", "60G", "4000000000").
func ParseQuantityBytes(q string) (int64, error) {
	s := strings.TrimSpace(q)
	if s == "" {
		return 0, nil
	}
	suffixes := []struct {
		suf  string
		mult float64
	}{
		{"Ti", math.Pow(1024, 4)},
		{"Gi", math.Pow(1024, 3)},
		{"Mi", math.Pow(1024, 2)},
		{"Ki", 1024},
		{"TB", 1e12},
		{"GB", 1e9},
		{"MB", 1e6},
		{"KB", 1e3},
		{"T", 1e12},
		{"G", 1e9},
		{"M", 1e6},
		{"K", 1e3},
		{"k", 1e3},
	}
	for _, entry := range suffixes {
		if strings.HasSuffix(s, entry.suf) {
			numPart := strings.TrimSpace(strings.TrimSuffix(s, entry.suf))
			val, err := strconv.ParseFloat(numPart, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid quantity %q: %w", q, err)
			}
			return int64(math.Round(val * entry.mult)), nil
		}
	}
	val, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid quantity %q: %w", q, err)
	}
	return int64(math.Round(val)), nil
}

// ParseDurationWithDefault parses Go durations ("250ms", "10m") with a safe fallback.
func ParseDurationWithDefault(raw string, fallback time.Duration) time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return fallback
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// EvaluatePodEviction checks whether evicting targetPod (with aggregated node/pod telemetry)
// complies with the governing CacheDisruptionBudget.
func EvaluatePodEviction(
	cdb v1alpha1.CacheDisruptionBudget,
	podAnnotations map[string]string,
	nodeAnnotations map[string]string,
	snap telemetry.PodSnapshot,
	drainOp *v1alpha1.NodeDrainOperation,
) Verdict {
	// 1. Honor explicit operator break-glass override on either Pod or Node.
	if isTruthy(podAnnotations[v1alpha1.BreakGlassAnnotation]) || isTruthy(nodeAnnotations[v1alpha1.BreakGlassAnnotation]) {
		return Verdict{
			Allowed:        true,
			BreakGlassUsed: true,
			PinnedKVBytes:  snap.PinnedKVBytes,
			ActiveRequests: snap.ActiveRequests,
			Reason:         "break-glass annotation clave.io/force-evict=true active",
		}
	}

	// 1b. Fail fast on unrecoverable RDU/GPU hardware or ECC faults when configured.
	if cdb.Spec.Policy.TopologyGuard != nil && cdb.Spec.Policy.TopologyGuard.FailFastOnHardwareFault && snap.HardwareFaults > 0 {
		return Verdict{
			Allowed:               true,
			HardwareFaultFailFast: true,
			PinnedKVBytes:         snap.PinnedKVBytes,
			ActiveRequests:        snap.ActiveRequests,
			ResidentExperts:       snap.ResidentExperts,
			Reason:                fmt.Sprintf("hardware fault detected (%d unrecoverable RDU/ECC fault(s)); failing fast to allow immediate eviction", snap.HardwareFaults),
		}
	}

	// 2. If an automated NodeDrainOperation completed progressive draining for this node, allow eviction.
	if drainOp != nil && drainOp.Status.EvictionPermitted {
		return Verdict{
			Allowed:        true,
			PinnedKVBytes:  snap.PinnedKVBytes,
			ActiveRequests: snap.ActiveRequests,
			Reason:         fmt.Sprintf("NodeDrainOperation %s completed progressive drain", drainOp.Metadata.Name),
		}
	}

	policy := cdb.Spec.Policy
	maxColdBytes, _ := ParseQuantityBytes(policy.MaxColdEvictionData)
	budgetDur := ParseDurationWithDefault(policy.MaxTransferBudget, 250*time.Millisecond)
	rttSec := (policy.FiberDistanceKm * fiberRTTMillisPerKm) / 1000.0

	// Compute wire transfer budget capacity when inter-pool bandwidth is specified.
	var wireBudgetBytes int64 = math.MaxInt64
	var projectedTransferSec float64
	if policy.AvailableLinkBandwidthGbps > 0 {
		netSec := math.Max(0, budgetDur.Seconds()-rttSec)
		wireBudgetBytes = int64(math.Floor(((policy.AvailableLinkBandwidthGbps * 1e9) * netSec) / 8.0))
		projectedTransferSec = ((float64(snap.PinnedKVBytes) * 8.0) / (policy.AvailableLinkBandwidthGbps * 1e9)) + rttSec
	}

	effectiveCap := maxColdBytes
	if effectiveCap <= 0 || (wireBudgetBytes < effectiveCap) {
		if wireBudgetBytes < math.MaxInt64 {
			effectiveCap = wireBudgetBytes
		}
	}

	out := Verdict{
		PinnedKVBytes:            snap.PinnedKVBytes,
		MaxAllowedBytes:          effectiveCap,
		ActiveRequests:           snap.ActiveRequests,
		QueuedRequests:           snap.QueuedRequests,
		ResidentExperts:          snap.ResidentExperts,
		ProjectedTransferSeconds: projectedTransferSec,
		TransferBudgetSeconds:    budgetDur.Seconds(),
	}

	coeSuffix := ""
	if snap.ResidentExperts > 0 {
		coeSuffix = fmt.Sprintf(", %d resident CoE experts", snap.ResidentExperts)
	}

	if snap.ActiveRequests > 0 || snap.QueuedRequests > 0 {
		out.Allowed = false
		out.Reason = fmt.Sprintf(
			"pod has %d running and %d queued inference requests (pinned KV: %s%s); progressive session drain required",
			snap.ActiveRequests, snap.QueuedRequests, FormatBytes(snap.PinnedKVBytes), coeSuffix,
		)
		return out
	}

	if effectiveCap > 0 && snap.PinnedKVBytes > effectiveCap {
		out.Allowed = false
		if policy.AvailableLinkBandwidthGbps > 0 {
			out.Reason = fmt.Sprintf(
				"pinned KV state %s%s requires %.2fs transfer at %.0f Gbps, exceeding %s CacheDisruptionBudget (%s max)",
				FormatBytes(snap.PinnedKVBytes), coeSuffix, projectedTransferSec, policy.AvailableLinkBandwidthGbps,
				budgetDur, FormatBytes(effectiveCap),
			)
		} else {
			out.Reason = fmt.Sprintf(
				"pinned KV state %s%s exceeds maxColdEvictionData %s",
				FormatBytes(snap.PinnedKVBytes), coeSuffix, FormatBytes(effectiveCap),
			)
		}
		return out
	}

	out.Allowed = true
	out.Reason = fmt.Sprintf("0 in-flight requests and pinned KV %s within disruption budget", FormatBytes(snap.PinnedKVBytes))
	return out
}

// FormatBytes renders byte counts in human-readable GiB/GB/MiB units for Kubernetes admission messages.
func FormatBytes(b int64) string {
	const gib = 1024 * 1024 * 1024
	const mib = 1024 * 1024
	if b >= gib {
		return fmt.Sprintf("%.2f GiB", float64(b)/float64(gib))
	}
	if b >= mib {
		return fmt.Sprintf("%.1f MiB", float64(b)/float64(mib))
	}
	return fmt.Sprintf("%d B", b)
}

// EvaluateTopologyConflict enforces rack-level and Composition-of-Experts (CoE) shard concurrency limits
// so Kubernetes never drains two sibling DataScale/GPU nodes holding the same hot working set simultaneously.
func EvaluateTopologyConflict(
	cdb v1alpha1.CacheDisruptionBudget,
	targetPod v1alpha1.CorePod,
	targetNode *v1alpha1.CoreNode,
	allPods []v1alpha1.CorePod,
	nodeMap map[string]v1alpha1.CoreNode,
	activeNDOs []v1alpha1.NodeDrainOperation,
) (bool, string) {
	g := cdb.Spec.Policy.TopologyGuard
	if g == nil || (g.TopologyLabelKey == "" && g.CoEShardLabelKey == "") {
		return false, ""
	}
	maxConcurrent := g.MaxConcurrentDrainsPerDomain
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}

	lookupLabel := func(key string, pod *v1alpha1.CorePod, node *v1alpha1.CoreNode) string {
		if key == "" {
			return ""
		}
		if pod != nil && pod.Metadata.Labels[key] != "" {
			return pod.Metadata.Labels[key]
		}
		if node != nil && node.Metadata.Labels[key] != "" {
			return node.Metadata.Labels[key]
		}
		return ""
	}

	targetTopo := lookupLabel(g.TopologyLabelKey, &targetPod, targetNode)
	targetShard := lookupLabel(g.CoEShardLabelKey, &targetPod, targetNode)
	if targetTopo == "" && targetShard == "" {
		return false, ""
	}

	podsByNode := make(map[string][]v1alpha1.CorePod)
	for _, p := range allPods {
		if p.Spec.NodeName != "" && p.Metadata.DeletionTimestamp == "" {
			podsByNode[p.Spec.NodeName] = append(podsByNode[p.Spec.NodeName], p)
		}
	}

	topoConflicts := 0
	shardConflicts := 0
	var topoPeer, shardPeer string

	for _, op := range activeNDOs {
		if op.Status.EvictionPermitted || op.Spec.BudgetRef != cdb.Metadata.Name || op.Spec.NodeName == targetPod.Spec.NodeName {
			continue
		}
		var peerNodePtr *v1alpha1.CoreNode
		if n, ok := nodeMap[op.Spec.NodeName]; ok {
			nCopy := n
			peerNodePtr = &nCopy
		}
		peerPods := podsByNode[op.Spec.NodeName]

		if targetTopo != "" {
			matched := lookupLabel(g.TopologyLabelKey, nil, peerNodePtr) == targetTopo
			for i := range peerPods {
				if lookupLabel(g.TopologyLabelKey, &peerPods[i], peerNodePtr) == targetTopo {
					matched = true
					break
				}
			}
			if matched {
				topoConflicts++
				if topoPeer == "" {
					topoPeer = op.Spec.NodeName
				}
			}
		}
		if targetShard != "" {
			matched := lookupLabel(g.CoEShardLabelKey, nil, peerNodePtr) == targetShard
			for i := range peerPods {
				if lookupLabel(g.CoEShardLabelKey, &peerPods[i], peerNodePtr) == targetShard {
					matched = true
					break
				}
			}
			if matched {
				shardConflicts++
				if shardPeer == "" {
					shardPeer = op.Spec.NodeName
				}
			}
		}
	}

	if targetShard != "" && shardConflicts >= maxConcurrent {
		return true, fmt.Sprintf(
			"CoE shard %s=%q already has %d active drain(s) (peer node %s; maxConcurrentDrainsPerDomain=%d)",
			g.CoEShardLabelKey, targetShard, shardConflicts, shardPeer, maxConcurrent,
		)
	}
	if targetTopo != "" && topoConflicts >= maxConcurrent {
		return true, fmt.Sprintf(
			"topology domain %s=%q already has %d active drain(s) (peer node %s; maxConcurrentDrainsPerDomain=%d)",
			g.TopologyLabelKey, targetTopo, topoConflicts, topoPeer, maxConcurrent,
		)
	}
	return false, ""
}

func isTruthy(v string) bool {
	s := strings.ToLower(strings.TrimSpace(v))
	return s == "true" || s == "1" || s == "emergency" || s == "yes"
}
