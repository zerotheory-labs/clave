package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	
	"github.com/clave-io/clave/pkg/metrics"
	"github.com/clave-io/clave/test/e2e/sim/netshape"
	
)

const scaledFullContextBytes = 5_000_000

type rduServer struct {
	mu              sync.RWMutex
	promoteMu       sync.Mutex
	rack            string
	site            string
	memoryTier      string
	offline         bool
	inFlightDecodes int64
	replicatedBytes int64
	sessions        map[string]int64
}

func (s *rduServer) ensureHBMHot() {
	s.mu.RLock()
	tier := s.memoryTier
	s.mu.RUnlock()
	if tier == "hbm-hot" {
		return
	}

	// Serialize DRAM -> HBM weight promotion across concurrent cold arrivals without holding s.mu
	// (so /metrics and /status remain non-blocking for Prometheus 2s scrapes).
	s.promoteMu.Lock()
	defer s.promoteMu.Unlock()

	s.mu.RLock()
	tier = s.memoryTier
	s.mu.RUnlock()
	if tier == "hbm-hot" {
		return
	}
	if tier == "dram-warm" {
		time.Sleep(1800 * time.Millisecond)
	} else {
		time.Sleep(5000 * time.Millisecond)
	}
	s.mu.Lock()
	s.memoryTier = "hbm-hot"
	s.mu.Unlock()
}

func main() {
	listen := flag.String("listen", ":8091", "HTTP listen address")
	rack := flag.String("rack", "rack-07", "Physical RDU rack identifier")
	site := flag.String("site", "metro-rdu-a", "Metro facility identifier")
	tier := flag.String("tier", string("hbm-hot"), "Initial SN50 3-tier weight state (hbm-hot | dram-warm | cold-unloaded)")
	seed := flag.Int("seed-sessions", 0, "Optional initial pinned 100K-token sessions in LMCache")
	flag.Parse()

	srv := &rduServer{
		rack:       *rack,
		site:       *site,
		memoryTier: string(*tier),
		sessions:   make(map[string]int64),
	}

	for i := 1; i <= *seed; i++ {
		srv.sessions[fmt.Sprintf("agent-session-%02d", i)] = scaledFullContextBytes
	}

	fullBuffer := bytes.Repeat([]byte("R"), scaledFullContextBytes)
	client := &http.Client{Timeout: 60 * time.Second}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		srv.mu.RLock()
		resp := map[string]any{
			"rack":           srv.rack,
			"site":           srv.site,
			"memoryTier":     srv.memoryTier,
			"offline":        srv.offline,
			"activeSessions": len(srv.sessions),
			"pinnedKVGB":     float64(len(srv.sessions)) * 5.00,
		}
		srv.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("/v1/decode", func(w http.ResponseWriter, r *http.Request) {
		srv.mu.RLock()
		isOff := srv.offline
		srv.mu.RUnlock()
		if isOff {
			http.Error(w, "rdu pod evicted / offline", http.StatusServiceUnavailable)
			return
		}

		atomic.AddInt64(&srv.inFlightDecodes, 1)
		defer atomic.AddInt64(&srv.inFlightDecodes, -1)

		sessionID := r.Header.Get("X-Session-ID")
		if sessionID == "" {
			sessionID = "ephemeral"
		}
		isReplica := r.Header.Get("X-Clave-Replication") == "true"

		start := time.Now()
		n, err := io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Re-check if rack was evicted mid-stream (simulating abrupt SIGTERM pod drain).
		srv.mu.RLock()
		isOffAfter := srv.offline
		srv.mu.RUnlock()
		if isOffAfter {
			http.Error(w, "rdu pod terminated mid-decode during naive drain", http.StatusServiceUnavailable)
			return
		}

		if !isReplica {
			srv.ensureHBMHot()
			time.Sleep(15 * time.Millisecond)
		}

		srv.mu.Lock()
		if !srv.offline {
			srv.sessions[sessionID] = scaledFullContextBytes
		}
		srv.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rack":               srv.rack,
			"site":               srv.site,
			"sessionID":          sessionID,
			"receivedScaledByte": n,
			"decodeMillis":       time.Since(start).Milliseconds(),
		})
	})

	mux.HandleFunc("/v1/weights/promote", func(w http.ResponseWriter, _ *http.Request) {
		srv.mu.RLock()
		prev := srv.memoryTier
		srv.mu.RUnlock()
		srv.ensureHBMHot()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rack":         srv.rack,
			"previousTier": prev,
			"currentTier":  "hbm-hot",
		})
	})

	// POST /v1/cache/replicate trickle-streams retained 5.0 MB scaled KV buffers to standby RDU pool capped at maxRateMbps.
	mux.HandleFunc("/v1/cache/replicate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TargetURL    string  `json:"targetURL"`
			MaxRateMbps  float64 `json:"maxRateMbps"`
			ClearAfterOK bool    `json:"clearAfterOK"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TargetURL == "" {
			http.Error(w, "targetURL required", http.StatusBadRequest)
			return
		}
		if req.MaxRateMbps <= 0 {
			req.MaxRateMbps = 25.0
		}

		srv.mu.RLock()
		ids := make([]string, 0, len(srv.sessions))
		for sid := range srv.sessions {
			ids = append(ids, sid)
		}
		srv.mu.RUnlock()
		sort.Strings(ids)

		// Pace background replication using a dedicated token-bucket shaper (e.g. 25 Mbps = 25% of 100 Mbps link).
		// To keep interactive benchmarks snappy while preserving exact link-share physics, support >= 25 Mbps pacing.
		repLimiter := netshape.NewLimiter(req.MaxRateMbps, 0.5)
		start := time.Now()
		migrated := 0

		for _, sid := range ids {
			pacedBody := repLimiter.WrapReader(r.Context(), bytes.NewReader(fullBuffer))
			outReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, req.TargetURL+"/v1/decode", pacedBody)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			outReq.Header.Set("X-Session-ID", sid)
			outReq.Header.Set("X-Clave-Replication", "true")
			outReq.Header.Set("Content-Type", "application/octet-stream")

			resp, err := client.Do(outReq)
			if err != nil {
				http.Error(w, fmt.Sprintf("replicate %s failed: %v", sid, err), http.StatusBadGateway)
				return
			}
			_ = resp.Body.Close()
			atomic.AddInt64(&srv.replicatedBytes, scaledFullContextBytes)
			migrated++
		}

		if req.ClearAfterOK {
			srv.mu.Lock()
			srv.sessions = make(map[string]int64)
			srv.mu.Unlock()
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"migratedSessions": migrated,
			"totalScaledMB":    migrated * 5,
			"elapsedMs":        time.Since(start).Milliseconds(),
		})
	})

	// POST /v1/admin/reset resets memory tier, session state, or simulates abrupt pod eviction for chaos trials.
	mux.HandleFunc("/v1/admin/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Tier          string `json:"tier"`
			ClearSessions bool   `json:"clearSessions"`
			Offline       bool   `json:"offline"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		srv.mu.Lock()
		if req.Tier != "" {
			srv.memoryTier = string(req.Tier)
		}
		if req.ClearSessions || req.Offline {
			srv.sessions = make(map[string]int64)
		}
		srv.offline = req.Offline
		srv.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rack":    srv.rack,
			"offline": req.Offline,
			"tier":    req.Tier,
		})
	})

	mux.HandleFunc("/v1/cache/clear", func(w http.ResponseWriter, _ *http.Request) {
		srv.mu.Lock()
		cleared := len(srv.sessions)
		srv.sessions = make(map[string]int64)
		srv.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"clearedSessions": cleared})
	})

	mux.HandleFunc("/v1/cache/has", func(w http.ResponseWriter, r *http.Request) {
		sid := r.URL.Query().Get("session_id")
		srv.mu.RLock()
		isOff := srv.offline
		_, ok := srv.sessions[sid]
		rackName := srv.rack
		srv.mu.RUnlock()
		if isOff {
			http.Error(w, "rack offline", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sessionID": sid, "cached": ok, "rack": rackName})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		srv.mu.RLock()
		count := len(srv.sessions)
		tierVal := 0.0
		if !srv.offline {
			if srv.memoryTier == "hbm-hot" {
				tierVal = 2.0
			} else if srv.memoryTier == "dram-warm" {
				tierVal = 1.0
			}
		}
		srv.mu.RUnlock()

		repGB := float64(atomic.LoadInt64(&srv.replicatedBytes)) / 1_000_000.0
		labels := map[string]string{"rack": srv.rack, "site": srv.site}
		inFlight := float64(atomic.LoadInt64(&srv.inFlightDecodes))
		pinnedBytes := float64(count) * 5.00 * 1e9
		metrics.WriteText(w, []metrics.Gauge{
			// Upstream standard OpenMetrics scraped by production clave-controller (lmcache-vllm driver):
			{Name: "lmcache_mp_l1_memory_usage_bytes", Help: "Bytes currently held in LMCache L1", Labels: labels, Value: pinnedBytes},
			{Name: "vllm:num_requests_running", Help: "Number of requests in model execution batches", Labels: labels, Value: inFlight},
			{Name: "vllm:kv_cache_usage_perc", Help: "Fraction of KV cache capacity used", Labels: labels, Value: float64(count) / 24.0},
			// Scale-across Grafana observability series:
			{Name: "clave_active_sessions", Help: "Active multi-turn inference sessions pinned on RDU rack", Labels: labels, Value: float64(count)},
			{Name: "clave_lmcache_pinned_gigabytes", Help: "Pinned KV cache state in GB on RDU decode pool", Labels: labels, Value: float64(count) * 5.00},
			{Name: "clave_rdu_memory_tier_ready", Help: "SN50 weight tier readiness (2=hbm-hot, 1=dram-warm, 0=cold/offline)", Labels: labels, Value: tierVal},
			{Name: "clave_replication_gigabytes_total", Help: "Cumulative LMCache state trickle-replicated in GB", Labels: labels, Value: repGB},
		})
	})

	log.Printf("[rdu-decode] rack=%s site=%s tier=%s seeded=%d listening on %s", *rack, *site, *tier, *seed, *listen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
