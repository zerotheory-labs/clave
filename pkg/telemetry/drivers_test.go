package telemetry

import (
	"strings"
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
)

func TestExtractVLLMV1AndLegacyMetrics(t *testing.T) {
	raw := `
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen/Qwen3-32B"} 14.0
# HELP vllm:num_requests_waiting Number of waiting requests.
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_waiting{engine="0",model_name="Qwen/Qwen3-32B",reason="capacity"} 3.0
# HELP vllm:kv_cache_usage_perc KV-cache usage. 1 means 100 percent usage.
# TYPE vllm:kv_cache_usage_perc gauge
vllm:kv_cache_usage_perc{engine="0",model_name="Qwen/Qwen3-32B"} 0.625
# TYPE vllm:prefix_cache_queries_total counter
vllm:prefix_cache_queries_total{model_name="Qwen/Qwen3-32B"} 200000
vllm:prefix_cache_hits_total{model_name="Qwen/Qwen3-32B"} 180000
`
	const cap64GiB = int64(64) * 1024 * 1024 * 1024
	snap, err := ExtractSnapshot(strings.NewReader(raw), v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverVLLM}, cap64GiB)
	if err != nil {
		t.Fatal(err)
	}
	if snap.ActiveRequests != 14 || snap.QueuedRequests != 3 {
		t.Fatalf("expected 14 active / 3 queued, got %d / %d", snap.ActiveRequests, snap.QueuedRequests)
	}
	expectedBytes := int64(40) * 1024 * 1024 * 1024 // 0.625 * 64 GiB = 40 GiB
	if snap.PinnedKVBytes != expectedBytes {
		t.Fatalf("expected %d pinned bytes (40 GiB), got %d", expectedBytes, snap.PinnedKVBytes)
	}
	if snap.PrefixHitRatio < 0.89 || snap.PrefixHitRatio > 0.91 {
		t.Fatalf("expected ~0.90 prefix hit ratio, got %f", snap.PrefixHitRatio)
	}
}

func TestExtractCompositeLMCacheVLLM(t *testing.T) {
	raw := `
lmcache_mp_l1_memory_usage_bytes{worker="0"} 6.0e+10
lmcache_mp_lookup_requested_total{model_name="kimi-k3"} 1200000
lmcache_mp_lookup_hit_total{model_name="kimi-k3"} 1140000
vllm:num_requests_running{model_name="kimi-k3"} 12
vllm:kv_cache_usage_perc{model_name="kimi-k3"} 0.50
`
	snap, err := ExtractSnapshot(strings.NewReader(raw), v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverLMCacheVLLM}, 80*1024*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if snap.PinnedKVBytes != 60_000_000_000 {
		t.Fatalf("expected exact LMCache 60 GB byte count, got %d", snap.PinnedKVBytes)
	}
	if snap.ActiveRequests != 12 {
		t.Fatalf("expected 12 active vLLM requests, got %d", snap.ActiveRequests)
	}
	if snap.PrefixHitRatio < 0.94 {
		t.Fatalf("expected ~0.95 LMCache hit ratio, got %f", snap.PrefixHitRatio)
	}
}

func TestExtractSGLangRadixAttentionMetrics(t *testing.T) {
	raw := `
sglang:num_running_reqs{phase="prefill"} 2
sglang:num_running_reqs{phase="decode"} 9
sglang:num_queue_reqs 1
sglang:kv_used_tokens 150000
sglang:kv_evictable_tokens 350000
sglang:max_total_num_tokens 1000000
`
	const cap100GB = int64(100_000_000_000)
	snap, err := ExtractSnapshot(strings.NewReader(raw), v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverSGLang}, cap100GB)
	if err != nil {
		t.Fatal(err)
	}
	// (150k + 350k) / 1000k = 0.50 * 100 GB = 50 GB (both active + radix-cached tokens protected!)
	if snap.PinnedKVBytes != 50_000_000_000 {
		t.Fatalf("expected 50 GB pinned+radix KV state, got %d", snap.PinnedKVBytes)
	}
	if snap.ActiveRequests != 11 || snap.QueuedRequests != 1 {
		t.Fatalf("expected 11 running (2 prefill + 9 decode) / 1 queued, got %d / %d", snap.ActiveRequests, snap.QueuedRequests)
	}
}
