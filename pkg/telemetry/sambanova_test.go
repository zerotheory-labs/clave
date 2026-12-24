package telemetry

import (
	"strings"
	"testing"

	"github.com/clave-io/clave/api/v1alpha1"
)

func TestExtractSambaNovaRDUMetrics(t *testing.T) {
	raw := `
# HELP sambanova_rdu_hbm_kv_cache_bytes Active KV cache resident in SN40L HBM
sambanova_rdu_hbm_kv_cache_bytes{rdu="0"} 32212254720
sambanova_rdu_hbm_kv_cache_bytes{rdu="1"} 32212254720
# HELP sambanova_rdu_ddr_coe_cache_bytes Warm KV + CoE expert checkpoints in host DDR
sambanova_rdu_ddr_coe_cache_bytes{node="sn40l-rack07-n1"} 536870912000
sambanova_rdu_coe_resident_experts{shard="coe-enterprise-a"} 24
sambanova_rdu_active_requests{shard="coe-enterprise-a"} 18
sambanova_rdu_queued_requests{shard="coe-enterprise-a"} 4
sambanova_rdu_prefix_cache_hits_total 92000
sambanova_rdu_prefix_cache_queries_total 100000
sambanova_rdu_uncorrectable_ecc_errors{rdu="1"} 1
`
	const cap2TiB = int64(2) * 1024 * 1024 * 1024 * 1024
	snap, err := ExtractSnapshot(strings.NewReader(raw), v1alpha1.TelemetrySpec{Driver: v1alpha1.DriverSambaNovaRDU}, cap2TiB)
	if err != nil {
		t.Fatal(err)
	}
	expectedHBM := int64(64424509440)  // 60 GiB across 2 RDUs
	expectedDDR := int64(536870912000) // 500 GiB in host DDR
	if snap.HBMKVBytes != expectedHBM || snap.DDRCacheBytes != expectedDDR {
		t.Fatalf("expected HBM=%d DDR=%d, got HBM=%d DDR=%d", expectedHBM, expectedDDR, snap.HBMKVBytes, snap.DDRCacheBytes)
	}
	if snap.PinnedKVBytes != expectedHBM+expectedDDR {
		t.Fatalf("expected combined PinnedKVBytes=%d, got %d", expectedHBM+expectedDDR, snap.PinnedKVBytes)
	}
	if snap.ResidentExperts != 24 {
		t.Fatalf("expected 24 resident CoE experts, got %d", snap.ResidentExperts)
	}
	if snap.ActiveRequests != 18 || snap.QueuedRequests != 4 {
		t.Fatalf("expected 18 active / 4 queued, got %d / %d", snap.ActiveRequests, snap.QueuedRequests)
	}
	if snap.PrefixHitRatio < 0.91 || snap.PrefixHitRatio > 0.93 {
		t.Fatalf("expected ~0.92 prefix hit ratio, got %f", snap.PrefixHitRatio)
	}
	if snap.HardwareFaults != 1 {
		t.Fatalf("expected 1 uncorrectable ECC fault, got %d", snap.HardwareFaults)
	}
}
