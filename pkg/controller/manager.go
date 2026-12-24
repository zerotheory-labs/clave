package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/disruption"
	"github.com/clave-io/clave/pkg/kube"
	"github.com/clave-io/clave/pkg/metrics"
	"github.com/clave-io/clave/pkg/telemetry"
)

type AdmissionReview struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Request    *AdmissionRequest  `json:"request,omitempty"`
	Response   *AdmissionResponse `json:"response,omitempty"`
}

type AdmissionRequest struct {
	UID       string          `json:"uid"`
	Namespace string          `json:"namespace"`
	Name      string          `json:"name"`
	Object    json.RawMessage `json:"object,omitempty"`
}

type AdmissionResponse struct {
	UID     string        `json:"uid"`
	Allowed bool          `json:"allowed"`
	Status  *StatusResult `json:"status,omitempty"`
}

type StatusResult struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Manager runs the production CacheDisruptionBudget reconciler, Node/Karpenter disruption watcher,
// progressive NodeDrainOperation state machine, and pods/eviction admission gate.
type Manager struct {
	Kube           *kube.Client
	Scraper        *telemetry.Scraper
	WatchNamespace string            // "" watches all namespaces cluster-wide
	PodEndpointMap map[string]string // Optional override map ("ns/pod" -> full metrics URL) for non-cluster networks/tests
	OnTrigger      func()            // Optional non-blocking callback invoked when webhook initiates a new NodeDrainOperation
	BypassWebhook  atomic.Bool

	evictionsAllowed    atomic.Int64
	evictionsBlocked    atomic.Int64
	evictionsBreakGlass atomic.Int64

	mu           sync.RWMutex
	latestCDBs   []v1alpha1.CacheDisruptionBudget
	activeDrains int
}

func NewManager(k *kube.Client, watchNS string) *Manager {
	return &Manager{
		Kube:           k,
		Scraper:        telemetry.NewScraper(3 * time.Second),
		WatchNamespace: watchNS,
		PodEndpointMap: make(map[string]string),
	}
}

func drainOpName(cdbName, nodeName string) string {
	cleanNode := strings.ToLower(strings.ReplaceAll(nodeName, "_", "-"))
	return fmt.Sprintf("drain-%s-%s", cdbName, cleanNode)
}

func nsKey(ns, name string) string {
	return ns + "/" + name
}

func (m *Manager) buildMetricsURL(pod v1alpha1.CorePod, spec v1alpha1.TelemetrySpec) string {
	key := nsKey(pod.Metadata.Namespace, pod.Metadata.Name)
	if override, ok := m.PodEndpointMap[key]; ok && override != "" {
		return override
	}
	if override, ok := m.PodEndpointMap[pod.Metadata.Name]; ok && override != "" {
		return override
	}
	if ann := pod.Metadata.Annotations["clave.io/metrics-url"]; ann != "" {
		return ann
	}
	port := spec.Port
	if port <= 0 {
		port = 8000
	}
	path := spec.Path
	if path == "" {
		path = "/metrics"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return fmt.Sprintf("http://%s:%d%s", pod.Status.PodIP, port, path)
}

func (m *Manager) scrapePod(ctx context.Context, pod v1alpha1.CorePod, spec v1alpha1.TelemetrySpec) (telemetry.PodSnapshot, error) {
	capBytes, _ := disruption.ParseQuantityBytes(spec.KVPoolCapacity)
	u := m.buildMetricsURL(pod, spec)
	snap, err := m.Scraper.ScrapeEndpoint(ctx, u, spec, capBytes)
	if err != nil {
		return telemetry.PodSnapshot{}, err
	}
	snap.PodName = pod.Metadata.Name
	snap.NodeName = pod.Spec.NodeName
	return snap, nil
}

// ReconcileOnce synchronizes all CacheDisruptionBudgets, detects newly cordoned or Karpenter-disrupted nodes,
// and advances active NodeDrainOperations.
func (m *Manager) ReconcileOnce(ctx context.Context) error {
	if m.Kube == nil {
		return nil
	}
	cdbs, err := m.Kube.ListCacheDisruptionBudgets(ctx, m.WatchNamespace)
	if err != nil {
		return err
	}
	nodes, err := m.Kube.ListNodes(ctx)
	if err != nil {
		return err
	}
	nodeMap := make(map[string]v1alpha1.CoreNode, len(nodes.Items))
	for _, n := range nodes.Items {
		nodeMap[n.Metadata.Name] = n
	}

	var updatedCDBs []v1alpha1.CacheDisruptionBudget
	for _, cdb := range cdbs.Items {
		pods, err := m.Kube.ListPods(ctx, cdb.Metadata.Namespace, cdb.Spec.Selector.MatchLabels)
		if err != nil {
			continue
		}

		var totalKV int64
		var totalRun, totalWait, matchedCount, drainingCount int
		podsByNode := make(map[string][]v1alpha1.CorePod)

		for _, pod := range pods.Items {
			if pod.Metadata.DeletionTimestamp != "" || pod.Status.Phase == "Succeeded" || pod.Status.Phase == "Failed" {
				continue
			}
			matchedCount++
			if pod.Metadata.Labels[v1alpha1.DefaultDrainingLabel] == "true" {
				drainingCount++
			}
			if pod.Spec.NodeName != "" {
				podsByNode[pod.Spec.NodeName] = append(podsByNode[pod.Spec.NodeName], pod)
			}
			if pod.Status.PodIP != "" || m.PodEndpointMap[pod.Metadata.Name] != "" || m.PodEndpointMap[nsKey(pod.Metadata.Namespace, pod.Metadata.Name)] != "" || pod.Metadata.Annotations["clave.io/metrics-url"] != "" {
				if snap, err := m.scrapePod(ctx, pod, cdb.Spec.Telemetry); err == nil {
					totalKV += snap.PinnedKVBytes
					totalRun += snap.ActiveRequests
					totalWait += snap.QueuedRequests

					// Dynamically toggle karpenter.sh/do-not-disrupt based on live per-pod KV warmth.
					if cdb.Spec.Policy.Karpenter != nil && cdb.Spec.Policy.Karpenter.ManageDoNotDisrupt {
						spotOnNode, _ := kube.DetectSpotInterruption(nodeMap[pod.Spec.NodeName])
						podVerdict := disruption.EvaluatePodEviction(cdb, nil, nil, snap, nil)
						shouldProtect := !podVerdict.Allowed && !spotOnNode
						currentlyProtected := pod.Metadata.Annotations[v1alpha1.KarpenterDoNotDisruptAnnotation] == "true"
						if shouldProtect && !currentlyProtected {
							_ = m.Kube.PatchPodAnnotations(ctx, pod.Metadata.Namespace, pod.Metadata.Name, map[string]string{v1alpha1.KarpenterDoNotDisruptAnnotation: "true"})
						} else if !shouldProtect && currentlyProtected {
							_ = m.Kube.PatchPodAnnotations(ctx, pod.Metadata.Namespace, pod.Metadata.Name, nil, v1alpha1.KarpenterDoNotDisruptAnnotation)
						}
					}
				}
			}
		}

		verdict := disruption.EvaluatePodEviction(cdb, nil, nil, telemetry.PodSnapshot{
			PinnedKVBytes:  totalKV,
			ActiveRequests: totalRun,
			QueuedRequests: totalWait,
		}, nil)

		st := v1alpha1.CacheDisruptionBudgetStatus{
			MatchedPods:         matchedCount,
			DrainingPods:        drainingCount,
			TotalPinnedKVBytes:  totalKV,
			TotalActiveRequests: totalRun,
			TotalQueuedRequests: totalWait,
			EvictionsAllowed:    verdict.Allowed,
			LastScrapedTime:     time.Now().UTC(),
			Message:             verdict.Reason,
		}
		_ = m.Kube.UpdateCacheDisruptionBudgetStatus(ctx, cdb.Metadata.Namespace, cdb.Metadata.Name, st)
		cdb.Status = st
		updatedCDBs = append(updatedCDBs, cdb)

		// Check whether any node hosting pods for this CDB has been cordoned or tainted by Karpenter / Cluster Autoscaler.
		for nodeName, nodePods := range podsByNode {
			nodeObj, ok := nodeMap[nodeName]
			if !ok {
				continue
			}
			if disrupted, trigger := kube.DetectNodeDisruption(nodeObj); disrupted && len(nodePods) > 0 {
				opName := drainOpName(cdb.Metadata.Name, nodeName)
				if _, err := m.Kube.GetNodeDrainOperation(ctx, cdb.Metadata.Namespace, opName); err != nil {
					_, createErr := m.Kube.CreateNodeDrainOperation(ctx, cdb.Metadata.Namespace, &v1alpha1.NodeDrainOperation{
						Metadata: v1alpha1.ObjectMeta{Name: opName, Namespace: cdb.Metadata.Namespace},
						Spec: v1alpha1.NodeDrainOperationSpec{
							NodeName:      nodeName,
							BudgetRef:     cdb.Metadata.Name,
							TriggerSource: trigger,
						},
					})
					if createErr == nil {
						m.Kube.EmitEvent(ctx, cdb.Metadata.Namespace, "CacheDisruptionBudget", cdb.Metadata.Name,
							"Normal", "NodeDisruptionDetected",
							fmt.Sprintf("Detected %s on node %s; starting progressive drain %s", trigger, nodeName, opName))
					}
				}
			}
		}
	}

	ndos, err := m.Kube.ListNodeDrainOperations(ctx, m.WatchNamespace)
	activeCount := 0
	if err == nil {
		cdbByKey := make(map[string]v1alpha1.CacheDisruptionBudget, len(updatedCDBs))
		for _, c := range updatedCDBs {
			cdbByKey[nsKey(c.Metadata.Namespace, c.Metadata.Name)] = c
		}
		for i := range ndos.Items {
			op := &ndos.Items[i]
			if op.Status.EvictionPermitted {
				// Once a drained node is uncordoned (or deleted/replaced) and no longer disrupted,
				// garbage-collect the completed NodeDrainOperation so future maintenance cycles are protected.
				nodeObj, exists := nodeMap[op.Spec.NodeName]
				disrupted := false
				if exists {
					disrupted, _ = kube.DetectNodeDisruption(nodeObj)
				}
				if !exists || !disrupted {
					_ = m.Kube.DeleteNodeDrainOperation(ctx, op.Metadata.Namespace, op.Metadata.Name)
				}
				continue
			}
			activeCount++
			if cdb, ok := cdbByKey[nsKey(op.Metadata.Namespace, op.Spec.BudgetRef)]; ok {
				spotNode, _ := kube.DetectSpotInterruption(nodeMap[op.Spec.NodeName])
				m.stepNodeDrain(ctx, cdb, op, spotNode)
			}
		}
	}

	m.mu.Lock()
	m.latestCDBs = updatedCDBs
	m.activeDrains = activeCount
	m.mu.Unlock()
	return nil
}

// stepNodeDrain executes endpoint isolation and standby pre-warming immediately on disruption detection
// (without artificial multi-tick delays), then monitors in-flight requests and prefix-cache quiet periods.
func (m *Manager) stepNodeDrain(ctx context.Context, cdb v1alpha1.CacheDisruptionBudget, op *v1alpha1.NodeDrainOperation, spotInterrupted bool) {
	st := op.Status
	if st.StartedAt == "" {
		st.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	t0, _ := time.Parse(time.RFC3339Nano, st.StartedAt)
	if !t0.IsZero() {
		st.ElapsedSeconds = math.Round(time.Since(t0).Seconds()*10) / 10
	}

	pods, err := m.Kube.ListPods(ctx, cdb.Metadata.Namespace, cdb.Spec.Selector.MatchLabels)
	if err != nil {
		return
	}
	var nodePods []v1alpha1.CorePod
	var nodeKV, nodeHBM, nodeDDR int64
	var nodeRun, nodeWait, nodeExperts, nodeFaults int
	for _, p := range pods.Items {
		if p.Spec.NodeName == op.Spec.NodeName && p.Metadata.DeletionTimestamp == "" {
			nodePods = append(nodePods, p)
			if snap, err := m.scrapePod(ctx, p, cdb.Spec.Telemetry); err == nil {
				nodeKV += snap.PinnedKVBytes
				nodeHBM += snap.HBMKVBytes
				nodeDDR += snap.DDRCacheBytes
				nodeExperts += snap.ResidentExperts
				nodeFaults += snap.HardwareFaults
				nodeRun += snap.ActiveRequests
				nodeWait += snap.QueuedRequests
			}
		}
	}
	st.PinnedKVBytes = nodeKV
	st.ActiveRequests = nodeRun + nodeWait

	nodeSnap := telemetry.PodSnapshot{
		PinnedKVBytes:   nodeKV,
		HBMKVBytes:      nodeHBM,
		DDRCacheBytes:   nodeDDR,
		ResidentExperts: nodeExperts,
		HardwareFaults:  nodeFaults,
		ActiveRequests:  nodeRun,
		QueuedRequests:  nodeWait,
	}

	prog := cdb.Spec.Policy.ProgressiveDrain
	if cdb.Spec.Policy.TopologyGuard != nil && cdb.Spec.Policy.TopologyGuard.FailFastOnHardwareFault && nodeFaults > 0 {
		st.Phase = v1alpha1.NodeDrainEvictionPermitted
		st.EvictionPermitted = true
		st.Message = fmt.Sprintf("hardware fault detected (%d unrecoverable RDU/ECC fault(s)); failing fast to allow immediate eviction", nodeFaults)
		_, _ = m.Kube.UpdateNodeDrainOperationStatus(ctx, op.Metadata.Namespace, op.Metadata.Name, st)
		return
	}

	isSpot := spotInterrupted || strings.HasPrefix(op.Spec.TriggerSource, "spot-interruption:")
	if isSpot && (cdb.Spec.Policy.Karpenter == nil || cdb.Spec.Policy.Karpenter.SpotEmergencyDrain) {
		st.SpotEmergency = true
	}

	maxDur := disruption.ParseDurationWithDefault(prog.MaxDrainDuration, 10*time.Minute)
	if st.SpotEmergency {
		spotRaw := ""
		if cdb.Spec.Policy.Karpenter != nil {
			spotRaw = cdb.Spec.Policy.Karpenter.SpotGraceDuration
		}
		spotGrace := disruption.ParseDurationWithDefault(spotRaw, 90*time.Second)
		if spotGrace < maxDur {
			maxDur = spotGrace
		}
	}
	if !t0.IsZero() && time.Since(t0) > maxDur && (st.SpotEmergency || prog.OnTimeout != v1alpha1.TimeoutHold) {
		st.Phase = v1alpha1.NodeDrainEvictionPermitted
		st.EvictionPermitted = true
		if st.SpotEmergency {
			st.Message = fmt.Sprintf("spot emergency grace (%s) elapsed; permitting eviction before VM termination", maxDur)
		} else {
			st.Message = fmt.Sprintf("maxDrainDuration (%s) elapsed with onTimeout=Allow; permitting eviction", maxDur)
		}
		_, _ = m.Kube.UpdateNodeDrainOperationStatus(ctx, op.Metadata.Namespace, op.Metadata.Name, st)
		return
	}

	if st.Phase == "" || st.Phase == v1alpha1.NodeDrainDetected {
		v := disruption.EvaluatePodEviction(cdb, nil, nil, nodeSnap, nil)
		if v.Allowed {
			st.Phase = v1alpha1.NodeDrainEvictionPermitted
			st.EvictionPermitted = true
			st.Message = "Node already within CacheDisruptionBudget; safe to evict immediately"
			_, _ = m.Kube.UpdateNodeDrainOperationStatus(ctx, op.Metadata.Namespace, op.Metadata.Name, st)
			return
		}
		st.Phase = v1alpha1.NodeDrainIsolatingEndpoints
	}

	// Execute endpoint label isolation immediately when entering IsolatingEndpoints.
	if st.Phase == v1alpha1.NodeDrainIsolatingEndpoints {
		drainLbl := prog.MarkPodDrainingLabel
		if drainLbl == "" {
			drainLbl = v1alpha1.DefaultDrainingLabel
		}
		var isolated []string
		for _, p := range nodePods {
			_ = m.Kube.PatchPodLabels(ctx, p.Metadata.Namespace, p.Metadata.Name, map[string]string{drainLbl: "true"}, prog.RemovePodLabelOnDrain)
			isolated = append(isolated, p.Metadata.Name)
		}
		st.IsolatedPods = isolated
		st.Phase = v1alpha1.NodeDrainPreWarmingStandby
	}

	// Trigger standby Deployment scale-up / pre-warm webhook immediately after isolation.
	if st.Phase == v1alpha1.NodeDrainPreWarmingStandby {
		if prog.StandbyDeploymentRef != nil {
			ns := prog.StandbyDeploymentRef.Namespace
			if ns == "" {
				ns = cdb.Metadata.Namespace
			}
			_ = m.Kube.EnsureDeploymentMinReplicas(ctx, ns, prog.StandbyDeploymentRef.Name, prog.StandbyDeploymentRef.MinWarmReplicas)
		}
		if prog.PreWarmWebhookURL != "" {
			urgency := "normal"
			if st.SpotEmergency {
				urgency = "spot-emergency"
			}
			payload, _ := json.Marshal(map[string]any{
				"nodeName":        op.Spec.NodeName,
				"budgetName":      cdb.Metadata.Name,
				"pinnedKVBytes":   nodeKV,
				"hbmKVBytes":      nodeHBM,
				"ddrCacheBytes":   nodeDDR,
				"residentExperts": nodeExperts,
				"urgency":         urgency,
				"spotEmergency":   st.SpotEmergency,
			})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, prog.PreWarmWebhookURL, bytes.NewReader(payload))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
				client := &http.Client{Timeout: 30 * time.Second}
				if m.Scraper != nil && m.Scraper.HTTP != nil {
					client = m.Scraper.HTTP
				}
				if resp, err := client.Do(req); err == nil {
					_ = resp.Body.Close()
				}
			}
		}
		st.StandbyPreWarmed = true
		st.Phase = v1alpha1.NodeDrainDrainingSessions
	}

	if st.Phase == v1alpha1.NodeDrainDrainingSessions {
		v := disruption.EvaluatePodEviction(cdb, nil, nil, nodeSnap, nil)
		quietDur := disruption.ParseDurationWithDefault(prog.SessionQuietPeriod, 15*time.Second)

		if nodeRun > 0 || nodeWait > 0 {
			st.QuietSince = ""
			st.Message = fmt.Sprintf("Isolated %d pod(s) from InferencePool; waiting for %d running and %d queued requests to finish",
				len(st.IsolatedPods), nodeRun, nodeWait)
		} else if st.SpotEmergency || v.Allowed || (st.StandbyPreWarmed && prog.PreWarmWebhookURL != "") {
			st.Phase = v1alpha1.NodeDrainEvictionPermitted
			st.EvictionPermitted = true
			st.Message = "0 in-flight requests and KV disruption budget satisfied; eviction permitted"
			m.Kube.EmitEvent(ctx, cdb.Metadata.Namespace, "CacheDisruptionBudget", cdb.Metadata.Name,
				"Normal", "CacheDrainComplete",
				fmt.Sprintf("Node %s drained cleanly in %.1fs; pod evictions unlocked", op.Spec.NodeName, st.ElapsedSeconds))
		} else {
			if st.QuietSince == "" {
				st.QuietSince = time.Now().UTC().Format(time.RFC3339Nano)
			}
			qStart, qErr := time.Parse(time.RFC3339Nano, st.QuietSince)
			if qErr == nil && time.Since(qStart) >= quietDur && st.StandbyPreWarmed {
				st.Phase = v1alpha1.NodeDrainEvictionPermitted
				st.EvictionPermitted = true
				st.Message = fmt.Sprintf("Isolated from InferencePool with 0 active requests across %s quiet period; eviction permitted", quietDur)
				m.Kube.EmitEvent(ctx, cdb.Metadata.Namespace, "CacheDisruptionBudget", cdb.Metadata.Name,
					"Normal", "CacheDrainComplete",
					fmt.Sprintf("Node %s completed %s prefix-affinity quiet period; pod evictions unlocked", op.Spec.NodeName, quietDur))
			} else {
				rem := quietDur
				if qErr == nil {
					rem = quietDur - time.Since(qStart)
					if rem < 0 {
						rem = 0
					}
				}
				st.Message = fmt.Sprintf("0 in-flight requests; holding passive KV prefix cache (%s) for %s quiet window",
					disruption.FormatBytes(nodeKV), rem.Round(100*time.Millisecond))
			}
		}
	}

	_, _ = m.Kube.UpdateNodeDrainOperationStatus(ctx, op.Metadata.Namespace, op.Metadata.Name, st)
}

// HandleEvictionAdmission evaluates Kubernetes pods/eviction AdmissionReviews.
func (m *Manager) HandleEvictionAdmission(w http.ResponseWriter, r *http.Request) {
	var review AdmissionReview
	if err := json.NewDecoder(r.Body).Decode(&review); err != nil || review.Request == nil {
		http.Error(w, "invalid AdmissionReview", http.StatusBadRequest)
		return
	}
	req := review.Request

	if m.BypassWebhook.Load() || m.Kube == nil {
		m.evictionsAllowed.Add(1)
		writeAdmission(w, req.UID, true, "")
		return
	}

	podName := req.Name
	podNS := req.Namespace
	if (podName == "" || podNS == "") && len(req.Object) > 0 {
		var obj struct {
			Metadata v1alpha1.ObjectMeta `json:"metadata"`
		}
		if json.Unmarshal(req.Object, &obj) == nil {
			if podName == "" {
				podName = obj.Metadata.Name
			}
			if podNS == "" {
				podNS = obj.Metadata.Namespace
			}
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	pod, err := m.Kube.GetPod(ctx, podNS, podName)
	if err != nil {
		// Pod already gone -> allow idempotently.
		m.evictionsAllowed.Add(1)
		writeAdmission(w, req.UID, true, "")
		return
	}

	cdbs, err := m.Kube.ListCacheDisruptionBudgets(ctx, podNS)
	if err != nil || len(cdbs.Items) == 0 {
		m.evictionsAllowed.Add(1)
		writeAdmission(w, req.UID, true, "")
		return
	}

	var matchedCDB *v1alpha1.CacheDisruptionBudget
	for i := range cdbs.Items {
		if kube.MatchLabels(cdbs.Items[i].Spec.Selector.MatchLabels, pod.Metadata.Labels) {
			matchedCDB = &cdbs.Items[i]
			break
		}
	}
	// Pods not covered by any CacheDisruptionBudget are never blocked.
	if matchedCDB == nil {
		m.evictionsAllowed.Add(1)
		writeAdmission(w, req.UID, true, "")
		return
	}

	var nodeObj *v1alpha1.CoreNode
	var nodeAnnotations map[string]string
	if pod.Spec.NodeName != "" {
		if n, err := m.Kube.GetNode(ctx, pod.Spec.NodeName); err == nil {
			nodeObj = n
			nodeAnnotations = n.Metadata.Annotations
		}
	}

	var drainOp *v1alpha1.NodeDrainOperation
	if pod.Spec.NodeName != "" {
		opName := drainOpName(matchedCDB.Metadata.Name, pod.Spec.NodeName)
		if existing, err := m.Kube.GetNodeDrainOperation(ctx, podNS, opName); err == nil {
			drainOp = existing
		}
	}

	snap, scrapeErr := m.scrapePod(ctx, *pod, matchedCDB.Spec.Telemetry)
	if scrapeErr != nil {
		log.Printf("[clave-webhook] scrape %s/%s warning: %v", podNS, podName, scrapeErr)
	}

	verdict := disruption.EvaluatePodEviction(*matchedCDB, pod.Metadata.Annotations, nodeAnnotations, snap, drainOp)
	if verdict.BreakGlassUsed {
		m.evictionsBreakGlass.Add(1)
	}

	// Enforce rack-level and CoE-shard topology concurrency limits unless break-glass or hardware-fault fail-fast is active.
	if !verdict.BreakGlassUsed && !verdict.HardwareFaultFailFast && matchedCDB.Spec.Policy.TopologyGuard != nil {
		activeNDOs, ndoErr := m.Kube.ListNodeDrainOperations(ctx, podNS)
		if ndoErr == nil && len(activeNDOs.Items) > 0 {
			var allPods []v1alpha1.CorePod
			if pl, err := m.Kube.ListPods(ctx, podNS, matchedCDB.Spec.Selector.MatchLabels); err == nil {
				allPods = pl.Items
			}
			nodeMap := make(map[string]v1alpha1.CoreNode)
			if nl, err := m.Kube.ListNodes(ctx); err == nil {
				for _, n := range nl.Items {
					nodeMap[n.Metadata.Name] = n
				}
			}
			if conflict, reason := disruption.EvaluateTopologyConflict(*matchedCDB, *pod, nodeObj, allPods, nodeMap, activeNDOs.Items); conflict {
				m.evictionsBlocked.Add(1)
				msg := fmt.Sprintf(
					"Clave CacheDisruptionBudget %q denied eviction of pod %s/%s on node %s: %s",
					matchedCDB.Metadata.Name, podNS, podName, pod.Spec.NodeName, reason,
				)
				log.Printf("[clave-webhook] DENIED eviction of %s/%s on node %s: %s", podNS, podName, pod.Spec.NodeName, reason)
				writeAdmission(w, req.UID, false, msg)
				return
			}
		}
	}

	if verdict.Allowed {
		m.evictionsAllowed.Add(1)
		log.Printf("[clave-webhook] ALLOWED eviction of %s/%s under CDB %q (%s)", podNS, podName, matchedCDB.Metadata.Name, verdict.Reason)
		writeAdmission(w, req.UID, true, "")
		return
	}

	// Automatically kick off a NodeDrainOperation when an eviction attempt hits a live stateful pod,
	// synchronously isolate the pod from InferencePool, and wake the reconcile loop immediately.
	if drainOp == nil && pod.Spec.NodeName != "" {
		prog := matchedCDB.Spec.Policy.ProgressiveDrain
		drainLbl := prog.MarkPodDrainingLabel
		if drainLbl == "" {
			drainLbl = v1alpha1.DefaultDrainingLabel
		}
		_ = m.Kube.PatchPodLabels(ctx, podNS, podName, map[string]string{drainLbl: "true"}, prog.RemovePodLabelOnDrain)

		opName := drainOpName(matchedCDB.Metadata.Name, pod.Spec.NodeName)
		_, _ = m.Kube.CreateNodeDrainOperation(ctx, podNS, &v1alpha1.NodeDrainOperation{
			Metadata: v1alpha1.ObjectMeta{Name: opName, Namespace: podNS},
			Spec: v1alpha1.NodeDrainOperationSpec{
				NodeName:      pod.Spec.NodeName,
				BudgetRef:     matchedCDB.Metadata.Name,
				TriggerSource: "eviction-webhook:policy/v1",
			},
		})
		if m.OnTrigger != nil {
			m.OnTrigger()
		}
	}

	m.evictionsBlocked.Add(1)
	msg := fmt.Sprintf(
		"Clave CacheDisruptionBudget %q denied eviction of pod %s/%s on node %s: %s (progressive drain initiated)",
		matchedCDB.Metadata.Name, podNS, podName, pod.Spec.NodeName, verdict.Reason,
	)
	log.Printf("[clave-webhook] DENIED eviction of %s/%s on node %s: %s", podNS, podName, pod.Spec.NodeName, verdict.Reason)
	writeAdmission(w, req.UID, false, msg)
}

func writeAdmission(w http.ResponseWriter, uid string, allowed bool, denyMessage string) {
	resp := &AdmissionResponse{UID: uid, Allowed: allowed}
	if !allowed {
		resp.Status = &StatusResult{
			Code:    http.StatusTooManyRequests,
			Message: denyMessage,
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(AdmissionReview{
		APIVersion: "admission.k8s.io/v1",
		Kind:       "AdmissionReview",
		Response:   resp,
	})
}

// HandleMetrics exposes controller self-observability gauges for Prometheus.
func (m *Manager) HandleMetrics(w http.ResponseWriter, _ *http.Request) {
	m.mu.RLock()
	cdbs := append([]v1alpha1.CacheDisruptionBudget(nil), m.latestCDBs...)
	drains := m.activeDrains
	m.mu.RUnlock()

	gauges := []metrics.Gauge{
		{Name: "clave_webhook_evictions_blocked_total", Help: "Cumulative Kubernetes pod evictions blocked by CacheDisruptionBudget", Value: float64(m.evictionsBlocked.Load())},
		{Name: "clave_webhook_evictions_allowed_total", Help: "Cumulative Kubernetes pod evictions permitted", Value: float64(m.evictionsAllowed.Load())},
		{Name: "clave_webhook_evictions_breakglass_total", Help: "Cumulative break-glass forced evictions via clave.io/force-evict", Value: float64(m.evictionsBreakGlass.Load())},
		{Name: "clave_node_drains_active", Help: "Number of in-progress progressive NodeDrainOperations", Value: float64(drains)},
	}
	for _, c := range cdbs {
		lbl := map[string]string{"namespace": c.Metadata.Namespace, "cdb": c.Metadata.Name}
		gauges = append(gauges,
			metrics.Gauge{Name: "clave_cdb_pinned_kv_bytes", Help: "Total pinned KV cache bytes across pods matched by CacheDisruptionBudget", Labels: lbl, Value: float64(c.Status.TotalPinnedKVBytes)},
			metrics.Gauge{Name: "clave_cdb_active_requests", Help: "Total active running inference requests across matched pods", Labels: lbl, Value: float64(c.Status.TotalActiveRequests)},
			metrics.Gauge{Name: "clave_cdb_matched_pods", Help: "Number of healthy serving pods matched by CacheDisruptionBudget", Labels: lbl, Value: float64(c.Status.MatchedPods)},
		)
	}
	metrics.WriteText(w, gauges)
}
