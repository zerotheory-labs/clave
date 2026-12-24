package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/clave-io/clave/pkg/metrics"
	"github.com/clave-io/clave/test/e2e/sim/netshape"
)

const (
	scaledWarmDeltaBytes   = 460_000
	scaledColdContextBytes = 5_000_000
)

type prefillRequest struct {
	SessionID          string  `json:"sessionID"`
	DecodeURL          string  `json:"decodeURL"`
	Rack               string  `json:"rack"`
	WarmHit            bool    `json:"warmHit"`
	TransferShareRatio float64 `json:"transferShareRatio,omitempty"`
}

func main() {
	listen := flag.String("listen", ":8090", "HTTP listen address")
	site := flag.String("site", "core-gpu", "GPU prefill site name")
	nixlRateMbps := flag.Float64("nixl-rate-mbps", 100.0, "1,000:1 scaled NIXL inter-site link bandwidth (100 Mbps == 100 Gbps)")
	fiberRTTMs := flag.Float64("fiber-rtt-ms", 1.0, "Metro optical fiber round-trip propagation delay (ms)")
	flag.Parse()

	warmPayload := bytes.Repeat([]byte("K"), scaledWarmDeltaBytes)
	coldPayload := bytes.Repeat([]byte("V"), scaledColdContextBytes)
	nixlLimiter := netshape.NewLimiter(*nixlRateMbps, *fiberRTTMs)

	var warmTransfers int64
	var coldTransfers int64

	client := &http.Client{Timeout: 45 * time.Second}
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/v1/prefill", func(w http.ResponseWriter, r *http.Request) {
		var req prefillRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		start := time.Now()

		payload := coldPayload
		mode := "cold-full-kv"
		if req.WarmHit {
			time.Sleep(25 * time.Millisecond)
			payload = warmPayload
			mode = "warm-delta-kv"
			atomic.AddInt64(&warmTransfers, 1)
		} else {
			time.Sleep(110 * time.Millisecond)
			atomic.AddInt64(&coldTransfers, 1)
		}

		_ = nixlLimiter.WaitRTT(r.Context())
		pacedBody := nixlLimiter.WrapReader(r.Context(), bytes.NewReader(payload))

		outReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, fmt.Sprintf("%s/v1/decode", req.DecodeURL), pacedBody)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		outReq.Header.Set("X-Session-ID", req.SessionID)
		outReq.Header.Set("Content-Type", "application/octet-stream")

		resp, err := client.Do(outReq)
		if err != nil {
			http.Error(w, fmt.Sprintf("nixl handoff to %s failed: %v", req.DecodeURL, err), http.StatusBadGateway)
			return
		}
		if resp.StatusCode >= 400 {
			_ = resp.Body.Close()
			http.Error(w, fmt.Sprintf("target decode %s returned HTTP %d", req.DecodeURL, resp.StatusCode), http.StatusBadGateway)
			return
		}

		var decBody map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&decBody)
		_ = resp.Body.Close()

		rackName := req.Rack
		if rStr, ok := decBody["rack"].(string); ok && rStr != "" {
			rackName = rStr
		}

		ttftMs := float64(time.Since(start).Microseconds()) / 1000.0
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"prefillSite":      *site,
			"sessionID":        req.SessionID,
			"transferMode":     mode,
			"scaledBytesSent":  len(payload),
			"endToEndTTFTMs":   ttftMs,
			"targetDecodePool": req.DecodeURL,
			"decodeRack":       rackName,
		})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		effGbps, totalGB := nixlLimiter.EffectiveGbps()
		labels := map[string]string{"site": *site}
		metrics.WriteText(w, []metrics.Gauge{
			{Name: "clave_nixl_effective_gbps", Help: "Rolling 2s inter-site NIXL throughput in production-equivalent Gbps", Labels: labels, Value: effGbps},
			{Name: "clave_nixl_streamed_gigabytes_total", Help: "Cumulative KV state streamed across NIXL in production-equivalent GB", Labels: labels, Value: totalGB},
			{Name: "clave_nixl_warm_transfers_total", Help: "Total 0.46 GB warm delta KV transfers", Labels: labels, Value: float64(atomic.LoadInt64(&warmTransfers))},
			{Name: "clave_nixl_cold_transfers_total", Help: "Total 5.0 GB cold full-context KV transfers", Labels: labels, Value: float64(atomic.LoadInt64(&coldTransfers))},
		})
	})

	log.Printf("[gpu-prefill] site=%s nixl=%.0fMbps rtt=%.1fms listening on %s", *site, *nixlRateMbps, *fiberRTTMs, *listen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
