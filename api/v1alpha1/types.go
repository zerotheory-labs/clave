package v1alpha1

import "time"

// TelemetryDriver identifies the upstream inference engine OpenMetrics schema.
type TelemetryDriver string

const (
	DriverVLLM         TelemetryDriver = "vllm"
	DriverLMCache      TelemetryDriver = "lmcache"
	DriverLMCacheVLLM  TelemetryDriver = "lmcache-vllm"
	DriverSGLang       TelemetryDriver = "sglang"
	DriverSambaNovaRDU TelemetryDriver = "sambanova-rdu"
	DriverCustom       TelemetryDriver = "custom"
)

// TimeoutAction defines admission behavior when maxDrainDuration elapses.
type TimeoutAction string

const (
	TimeoutAllow TimeoutAction = "Allow"
	TimeoutHold  TimeoutAction = "Hold"
)

// NodeDrainPhase tracks the automatic progressive drain lifecycle for a disrupted node.
type NodeDrainPhase string

const (
	NodeDrainDetected           NodeDrainPhase = "Detected"
	NodeDrainIsolatingEndpoints NodeDrainPhase = "IsolatingEndpoints"
	NodeDrainPreWarmingStandby  NodeDrainPhase = "PreWarmingStandby"
	NodeDrainDrainingSessions   NodeDrainPhase = "DrainingSessions"
	NodeDrainEvictionPermitted  NodeDrainPhase = "EvictionPermitted"
)

// BreakGlassAnnotation allows operators to bypass CacheDisruptionBudget during hardware emergencies.
const BreakGlassAnnotation = "clave.io/force-evict"

// DefaultDrainingLabel is applied to pods on cordoned/disrupted nodes so upstream routers exclude new sessions.
const DefaultDrainingLabel = "clave.io/draining"

// KarpenterDoNotDisruptAnnotation prevents Karpenter from consolidating pods with warm KV state.
const KarpenterDoNotDisruptAnnotation = "karpenter.sh/do-not-disrupt"

type ListMeta struct {
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type ObjectMeta struct {
	Name              string            `json:"name"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty"`
	Generation        int64             `json:"generation,omitempty"`
	DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
}

type LabelSelector struct {
	MatchLabels map[string]string `json:"matchLabels,omitempty"`
}

type ObjectReference struct {
	APIGroup  string `json:"apiGroup,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
}

// CacheDisruptionBudget protects stateful inference pods from uncoordinated KV-cache eviction storms.
type CacheDisruptionBudget struct {
	APIVersion string                      `json:"apiVersion"`
	Kind       string                      `json:"kind"`
	Metadata   ObjectMeta                  `json:"metadata"`
	Spec       CacheDisruptionBudgetSpec   `json:"spec"`
	Status     CacheDisruptionBudgetStatus `json:"status,omitempty"`
}

type CacheDisruptionBudgetList struct {
	APIVersion string                  `json:"apiVersion"`
	Kind       string                  `json:"kind"`
	Metadata   ListMeta                `json:"metadata"`
	Items      []CacheDisruptionBudget `json:"items"`
}

type CacheDisruptionBudgetSpec struct {
	Selector         LabelSelector     `json:"selector"`
	InferencePoolRef *ObjectReference  `json:"inferencePoolRef,omitempty"`
	Telemetry        TelemetrySpec     `json:"telemetry"`
	Policy           DisruptionPolicy  `json:"policy"`
}

type CustomMetricMapping struct {
	KVBytesGauge        string  `json:"kvBytesGauge,omitempty"`
	KVRatioGauge        string  `json:"kvRatioGauge,omitempty"`
	ActiveRequestsGauge string  `json:"activeRequestsGauge,omitempty"`
	QueuedRequestsGauge string  `json:"queuedRequestsGauge,omitempty"`
	ByteMultiplier      float64 `json:"byteMultiplier,omitempty"`
}

type TelemetrySpec struct {
	Driver         TelemetryDriver      `json:"driver"`
	Port           int                  `json:"port,omitempty"`
	Path           string               `json:"path,omitempty"`
	KVPoolCapacity string               `json:"kvPoolCapacity,omitempty"`
	CustomMetrics  *CustomMetricMapping `json:"customMetrics,omitempty"`
}

type StandbyDeploymentRef struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace,omitempty"`
	MinWarmReplicas int32  `json:"minWarmReplicas"`
}

type ProgressiveDrainSpec struct {
	MarkPodDrainingLabel  string                `json:"markPodDrainingLabel,omitempty"`
	RemovePodLabelOnDrain string                `json:"removePodLabelOnDrain,omitempty"`
	StandbyDeploymentRef  *StandbyDeploymentRef `json:"standbyDeploymentRef,omitempty"`
	PreWarmWebhookURL     string                `json:"preWarmWebhookURL,omitempty"`
	SessionQuietPeriod    string                `json:"sessionQuietPeriod,omitempty"`
	MaxDrainDuration      string                `json:"maxDrainDuration,omitempty"`
	OnTimeout             TimeoutAction         `json:"onTimeout,omitempty"`
}

type TopologyGuardSpec struct {
	TopologyLabelKey             string `json:"topologyLabelKey,omitempty"`
	CoEShardLabelKey             string `json:"coeShardLabelKey,omitempty"`
	MaxConcurrentDrainsPerDomain int    `json:"maxConcurrentDrainsPerDomain,omitempty"`
	FailFastOnHardwareFault      bool   `json:"failFastOnHardwareFault,omitempty"`
}

type KarpenterSpec struct {
	ManageDoNotDisrupt bool   `json:"manageDoNotDisrupt,omitempty"`
	SpotEmergencyDrain bool   `json:"spotEmergencyDrain,omitempty"`
	SpotGraceDuration  string `json:"spotGraceDuration,omitempty"`
}

type DisruptionPolicy struct {
	MaxColdEvictionData        string               `json:"maxColdEvictionData,omitempty"`
	AvailableLinkBandwidthGbps float64              `json:"availableLinkBandwidthGbps,omitempty"`
	MaxTransferBudget          string               `json:"maxTransferBudget,omitempty"`
	FiberDistanceKm            float64              `json:"fiberDistanceKm,omitempty"`
	TopologyGuard              *TopologyGuardSpec   `json:"topologyGuard,omitempty"`
	Karpenter                  *KarpenterSpec       `json:"karpenter,omitempty"`
	ProgressiveDrain           ProgressiveDrainSpec `json:"progressiveDrain,omitempty"`
}

type CacheDisruptionBudgetStatus struct {
	MatchedPods         int       `json:"matchedPods"`
	DrainingPods        int       `json:"drainingPods"`
	TotalPinnedKVBytes  int64     `json:"totalPinnedKVBytes"`
	TotalActiveRequests int       `json:"totalActiveRequests"`
	TotalQueuedRequests int       `json:"totalQueuedRequests"`
	EvictionsAllowed    bool      `json:"evictionsAllowed"`
	ObservedGeneration  int64     `json:"observedGeneration,omitempty"`
	LastScrapedTime     time.Time `json:"lastScrapedTime,omitempty"`
	Message             string    `json:"message,omitempty"`
}

// NodeDrainOperation tracks progressive cache draining triggered by kubectl drain, Karpenter, or Cluster Autoscaler.
type NodeDrainOperation struct {
	APIVersion string                   `json:"apiVersion"`
	Kind       string                   `json:"kind"`
	Metadata   ObjectMeta               `json:"metadata"`
	Spec       NodeDrainOperationSpec   `json:"spec"`
	Status     NodeDrainOperationStatus `json:"status,omitempty"`
}

type NodeDrainOperationList struct {
	APIVersion string               `json:"apiVersion"`
	Kind       string               `json:"kind"`
	Metadata   ListMeta             `json:"metadata"`
	Items      []NodeDrainOperation `json:"items"`
}

type NodeDrainOperationSpec struct {
	NodeName      string `json:"nodeName"`
	BudgetRef     string `json:"budgetRef"`
	TriggerSource string `json:"triggerSource"`
}

type NodeDrainOperationStatus struct {
	Phase              NodeDrainPhase `json:"phase"`
	EvictionPermitted  bool           `json:"evictionPermitted"`
	SpotEmergency      bool           `json:"spotEmergency,omitempty"`
	PinnedKVBytes      int64          `json:"pinnedKVBytes"`
	ActiveRequests     int            `json:"activeRequests"`
	IsolatedPods       []string       `json:"isolatedPods,omitempty"`
	StandbyPreWarmed   bool           `json:"standbyPreWarmed"`
	QuietSince         string         `json:"quietSince,omitempty"`
	StartedAt          string         `json:"startedAt,omitempty"`
	ElapsedSeconds     float64        `json:"elapsedSeconds"`
	Message            string         `json:"message,omitempty"`
}

// Minimal core Kubernetes wire structs (avoids multi-hundred-MB k8s.io/api dependency graph).
type CoreNode struct {
	Metadata ObjectMeta   `json:"metadata"`
	Spec     CoreNodeSpec `json:"spec"`
	Status   NodeStatus   `json:"status,omitempty"`
}

type CoreNodeList struct {
	Metadata ListMeta   `json:"metadata"`
	Items    []CoreNode `json:"items"`
}

type CoreNodeSpec struct {
	Unschedulable bool        `json:"unschedulable,omitempty"`
	Taints        []NodeTaint `json:"taints,omitempty"`
}

type NodeTaint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect,omitempty"`
}

type NodeCondition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type NodeStatus struct {
	Conditions []NodeCondition `json:"conditions,omitempty"`
}

type CorePod struct {
	Metadata ObjectMeta    `json:"metadata"`
	Spec     CorePodSpec   `json:"spec"`
	Status   CorePodStatus `json:"status"`
}

type CorePodList struct {
	Metadata ListMeta  `json:"metadata"`
	Items    []CorePod `json:"items"`
}

type CorePodSpec struct {
	NodeName string `json:"nodeName,omitempty"`
}

type CorePodStatus struct {
	Phase string `json:"phase,omitempty"`
	PodIP string `json:"podIP,omitempty"`
}
