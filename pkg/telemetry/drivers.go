package telemetry

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
)

// PodSnapshot holds normalized KV-cache and in-flight request state scraped from one serving pod.
type PodSnapshot struct {
	PodName           string
	NodeName          string
	Endpoint          string
	Driver            v1alpha1.TelemetryDriver
	PinnedKVBytes     int64
	HBMKVBytes        int64   // HBM tier KV cache bytes (e.g. RDU/GPU HBM)
	DDRCacheBytes     int64   // Host DDR tier KV + CoE checkpoint cache bytes (SambaNova SN40L)
	ResidentExperts   int     // Hot Composition-of-Experts (CoE) models/adapters pinned in memory
	HardwareFaults    int     // Unrecoverable RDU/GPU ECC or hardware health faults
	KVCacheUsageRatio float64 // 0.0 .. 1.0 when reported
	PrefixHitRatio    float64 // 0.0 .. 1.0 when reported
	ActiveRequests    int
	QueuedRequests    int
	ScrapedAt         time.Time
}

// Scraper fetches and normalizes OpenMetrics endpoints from serving pods.
type Scraper struct {
	HTTP *http.Client
}

func NewScraper(timeout time.Duration) *Scraper {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Scraper{
		HTTP: &http.Client{Timeout: timeout},
	}
}

func (s *Scraper) ScrapeEndpoint(ctx context.Context, url string, spec v1alpha1.TelemetrySpec, capacityBytes int64) (PodSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return PodSnapshot{}, err
	}
	resp, err := s.HTTP.Do(req)
	if err != nil {
		return PodSnapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return PodSnapshot{}, fmt.Errorf("metrics endpoint %s returned HTTP %d", url, resp.StatusCode)
	}
	snap, err := ExtractSnapshot(resp.Body, spec, capacityBytes)
	if err != nil {
		return PodSnapshot{}, err
	}
	snap.Endpoint = url
	snap.ScrapedAt = time.Now().UTC()
	return snap, nil
}

// ExtractSnapshot converts parsed OpenMetrics samples into a normalized PodSnapshot
// according to upstream vLLM (V1 & v0), LMCache MP, SGLang, or custom metric schemas.
func ExtractSnapshot(r io.Reader, spec v1alpha1.TelemetrySpec, capacityBytes int64) (PodSnapshot, error) {
	samples, err := ParseOpenMetrics(r)
	if err != nil {
		return PodSnapshot{}, err
	}

	driver := spec.Driver
	if driver == "" {
		driver = v1alpha1.DriverLMCacheVLLM
	}
	snap := PodSnapshot{Driver: driver}

	// Aggregate sums and maximums by metric name across multi-model/phase label sets.
	sums := make(map[string]float64)
	maxs := make(map[string]float64)
	seen := make(map[string]bool)
	for _, sm := range samples {
		sums[sm.Name] += sm.Value
		if !seen[sm.Name] || sm.Value > maxs[sm.Name] {
			maxs[sm.Name] = sm.Value
			seen[sm.Name] = true
		}
	}

	firstPresentMax := func(names ...string) (float64, bool) {
		for _, n := range names {
			if seen[n] {
				return maxs[n], true
			}
		}
		return 0, false
	}
	firstPresentSum := func(names ...string) (float64, bool) {
		for _, n := range names {
			if seen[n] {
				return sums[n], true
			}
		}
		return 0, false
	}

	switch driver {
	case v1alpha1.DriverVLLM:
		// vLLM V1 exposes vllm:kv_cache_usage_perc (0..1); legacy vLLM v0 exposed vllm:gpu_cache_usage_perc.
		if ratio, ok := firstPresentMax("vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc"); ok {
			snap.KVCacheUsageRatio = clampRatio(ratio)
			if capacityBytes > 0 {
				snap.PinnedKVBytes = int64(math.Round(snap.KVCacheUsageRatio * float64(capacityBytes)))
			}
		}
		if run, ok := firstPresentSum("vllm:num_requests_running"); ok {
			snap.ActiveRequests = int(math.Round(run))
		}
		if wait, ok := firstPresentSum("vllm:num_requests_waiting"); ok {
			snap.QueuedRequests = int(math.Round(wait))
		}
		hits, hasHits := firstPresentSum("vllm:prefix_cache_hits_total", "vllm:prefix_cache_hits")
		queries, hasQ := firstPresentSum("vllm:prefix_cache_queries_total", "vllm:prefix_cache_queries")
		if hasHits && hasQ && queries > 0 {
			snap.PrefixHitRatio = clampRatio(hits / queries)
		} else if rate, ok := firstPresentMax("vllm:gpu_prefix_cache_hit_rate"); ok {
			snap.PrefixHitRatio = clampRatio(rate)
		}

	case v1alpha1.DriverLMCache:
		if b, ok := firstPresentSum("lmcache_mp_l1_memory_usage_bytes", "lmcache:local_cache_usage_bytes", "lmcache_local_cache_usage_bytes"); ok {
			snap.PinnedKVBytes = int64(math.Round(b))
			if capacityBytes > 0 {
				snap.KVCacheUsageRatio = clampRatio(b / float64(capacityBytes))
			}
		}
		hits, hasHits := firstPresentSum("lmcache_mp_lookup_hit_total", "lmcache_mp_lookup_hit")
		req, hasReq := firstPresentSum("lmcache_mp_lookup_requested_total", "lmcache_mp_lookup_requested")
		if hasHits && hasReq && req > 0 {
			snap.PrefixHitRatio = clampRatio(hits / req)
		}

	case v1alpha1.DriverLMCacheVLLM:
		// Composite driver: prefer exact LMCache L1 byte gauge when present, otherwise derive from vLLM usage ratio.
		vllmSnap, _ := extractFromMaps(v1alpha1.DriverVLLM, spec, capacityBytes, sums, maxs, seen)
		lmSnap, _ := extractFromMaps(v1alpha1.DriverLMCache, spec, capacityBytes, sums, maxs, seen)
		snap = vllmSnap
		snap.Driver = v1alpha1.DriverLMCacheVLLM
		if lmSnap.PinnedKVBytes > 0 {
			snap.PinnedKVBytes = lmSnap.PinnedKVBytes
			if capacityBytes > 0 {
				snap.KVCacheUsageRatio = clampRatio(float64(lmSnap.PinnedKVBytes) / float64(capacityBytes))
			}
		}
		if lmSnap.PrefixHitRatio > 0 {
			snap.PrefixHitRatio = lmSnap.PrefixHitRatio
		}

	case v1alpha1.DriverSGLang:
		// SGLang RadixAttention metrics: sglang:kv_used_tokens + sglang:kv_evictable_tokens / sglang:max_total_num_tokens,
		// or fallback to sglang:token_usage (0..1).
		usedTok, hasUsed := firstPresentSum("sglang:kv_used_tokens", "sglang:num_used_tokens")
		evictTok, _ := firstPresentSum("sglang:kv_evictable_tokens")
		maxTok, hasMax := firstPresentMax("sglang:max_total_num_tokens")
		if hasUsed && hasMax && maxTok > 0 {
			snap.KVCacheUsageRatio = clampRatio((usedTok + evictTok) / maxTok)
		} else if ratio, ok := firstPresentMax("sglang:token_usage"); ok {
			snap.KVCacheUsageRatio = clampRatio(ratio)
		}
		if capacityBytes > 0 {
			snap.PinnedKVBytes = int64(math.Round(snap.KVCacheUsageRatio * float64(capacityBytes)))
		}
		if run, ok := firstPresentSum("sglang:num_running_reqs"); ok {
			snap.ActiveRequests = int(math.Round(run))
		}
		if q, ok := firstPresentSum("sglang:num_queue_reqs"); ok {
			snap.QueuedRequests = int(math.Round(q))
		}
		if hit, ok := firstPresentMax("sglang:cache_hit_rate"); ok {
			snap.PrefixHitRatio = clampRatio(hit)
		}

	case v1alpha1.DriverSambaNovaRDU:
		// SambaNova SN40L / DataScale three-tier memory (SRAM + HBM + host DDR) and CoE residency.
		if hbm, ok := firstPresentSum("sambanova_rdu_hbm_kv_cache_bytes", "sambastack_hbm_kv_bytes"); ok {
			snap.HBMKVBytes = int64(math.Round(hbm))
		} else if ratio, ok := firstPresentMax("sambanova_rdu_hbm_kv_utilization", "sambastack_hbm_kv_utilization"); ok {
			snap.KVCacheUsageRatio = clampRatio(ratio)
			if capacityBytes > 0 {
				snap.HBMKVBytes = int64(math.Round(snap.KVCacheUsageRatio * float64(capacityBytes)))
			}
		}
		if ddr, ok := firstPresentSum("sambanova_rdu_ddr_kv_cache_bytes", "sambanova_rdu_ddr_coe_cache_bytes", "sambastack_ddr_cache_bytes"); ok {
			snap.DDRCacheBytes = int64(math.Round(ddr))
		}
		snap.PinnedKVBytes = snap.HBMKVBytes + snap.DDRCacheBytes
		if capacityBytes > 0 && snap.PinnedKVBytes > 0 && snap.KVCacheUsageRatio == 0 {
			snap.KVCacheUsageRatio = clampRatio(float64(snap.PinnedKVBytes) / float64(capacityBytes))
		}
		if experts, ok := firstPresentSum("sambanova_rdu_coe_resident_experts", "sambastack_coe_loaded_experts"); ok {
			snap.ResidentExperts = int(math.Round(experts))
		}
		if run, ok := firstPresentSum("sambanova_rdu_active_requests", "sambastack_requests_running", "vllm:num_requests_running"); ok {
			snap.ActiveRequests = int(math.Round(run))
		}
		if q, ok := firstPresentSum("sambanova_rdu_queued_requests", "sambastack_requests_waiting", "vllm:num_requests_waiting"); ok {
			snap.QueuedRequests = int(math.Round(q))
		}
		if hit, ok := firstPresentMax("sambanova_rdu_prefix_cache_hit_ratio", "sambastack_prefix_cache_hit_ratio"); ok {
			snap.PrefixHitRatio = clampRatio(hit)
		} else {
			hits, hasHits := firstPresentSum("sambanova_rdu_prefix_cache_hits_total")
			queries, hasQ := firstPresentSum("sambanova_rdu_prefix_cache_queries_total")
			if hasHits && hasQ && queries > 0 {
				snap.PrefixHitRatio = clampRatio(hits / queries)
			}
		}
		if faults, ok := firstPresentSum("sambanova_rdu_uncorrectable_ecc_errors", "sambanova_rdu_hardware_faults", "sambastack_rdu_unhealthy_count"); ok {
			snap.HardwareFaults = int(math.Round(faults))
		}

	case v1alpha1.DriverCustom:
		if spec.CustomMetrics != nil {
			cm := spec.CustomMetrics
			mult := cm.ByteMultiplier
			if mult <= 0 {
				mult = 1.0
			}
			if cm.KVBytesGauge != "" && seen[cm.KVBytesGauge] {
				snap.PinnedKVBytes = int64(math.Round(sums[cm.KVBytesGauge] * mult))
			} else if cm.KVRatioGauge != "" && seen[cm.KVRatioGauge] {
				snap.KVCacheUsageRatio = clampRatio(maxs[cm.KVRatioGauge])
				if capacityBytes > 0 {
					snap.PinnedKVBytes = int64(math.Round(snap.KVCacheUsageRatio * float64(capacityBytes)))
				}
			}
			if cm.ActiveRequestsGauge != "" && seen[cm.ActiveRequestsGauge] {
				snap.ActiveRequests = int(math.Round(sums[cm.ActiveRequestsGauge]))
			}
			if cm.QueuedRequestsGauge != "" && seen[cm.QueuedRequestsGauge] {
				snap.QueuedRequests = int(math.Round(sums[cm.QueuedRequestsGauge]))
			}
		}
	default:
		return PodSnapshot{}, fmt.Errorf("unsupported telemetry driver %q", strings.TrimSpace(string(driver)))
	}

	return snap, nil
}

func extractFromMaps(
	driver v1alpha1.TelemetryDriver,
	spec v1alpha1.TelemetrySpec,
	capacityBytes int64,
	sums, maxs map[string]float64,
	seen map[string]bool,
) (PodSnapshot, error) {
	var b strings.Builder
	for k, v := range sums {
		if maxs[k] != v {
			fmt.Fprintf(&b, "%s %g\n", k, maxs[k])
		} else {
			fmt.Fprintf(&b, "%s %g\n", k, v)
		}
	}
	_ = seen
	subSpec := spec
	subSpec.Driver = driver
	return ExtractSnapshot(strings.NewReader(b.String()), subSpec, capacityBytes)
}

func clampRatio(v float64) float64 {
	if v < 0 {
		return 0
	}
	// Normalize engines accidentally configured as 0..100 percentages if > 1.0001.
	if v > 1.0001 && v <= 100.0 {
		v = v / 100.0
	}
	if v > 1.0 {
		return 1.0
	}
	return v
}
