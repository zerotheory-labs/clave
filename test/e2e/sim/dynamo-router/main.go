package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/clave-io/clave/pkg/metrics"
)

const slidingWindowSize = 24

type routerState struct {
	mu              sync.RWMutex
	prefillURL      string
	primaryDecode   string
	standbyDecode   string
	sloTTFTMs       float64
	primaryCordoned bool
	affinityTable   map[string]string

	// Telemetry state for Prometheus / Grafana
	warmTurnsTotal   int64
	coldTurnsTotal   int64
	failedTurnsTotal int64
	sloBreachesTotal int64
	recentTTFT       []float64
	recentWarm       []bool
	lastTTFTMs       float64
}

func (s *routerState) recordTurn(ttftMs float64, warm bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if warm {
		s.warmTurnsTotal++
	} else {
		s.coldTurnsTotal++
	}
	if ttftMs > s.sloTTFTMs {
		s.sloBreachesTotal++
	}
	s.lastTTFTMs = ttftMs
	s.recentTTFT = append(s.recentTTFT, ttftMs)
	if len(s.recentTTFT) > slidingWindowSize {
		s.recentTTFT = s.recentTTFT[len(s.recentTTFT)-slidingWindowSize:]
	}
	s.recentWarm = append(s.recentWarm, warm)
	if len(s.recentWarm) > slidingWindowSize {
		s.recentWarm = s.recentWarm[len(s.recentWarm)-slidingWindowSize:]
	}
}

func (s *routerState) recordFailure() {
	s.mu.Lock()
	s.failedTurnsTotal++
	s.mu.Unlock()
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	listen := flag.String("listen", ":8080", "HTTP listen address")
	prefillURL := flag.String("prefill", "http://127.0.0.1:8090", "GPU prefill pool endpoint")
	primaryURL := flag.String("decode-primary", "http://127.0.0.1:8091", "Primary RDU decode pool endpoint")
	standbyURL := flag.String("decode-standby", "http://127.0.0.1:8092", "Standby RDU decode pool endpoint")
	sloMs := flag.Float64("slo-ttft-ms", 500.0, "Target maximum Time-to-First-Token SLO (ms)")
	flag.Parse()

	st := &routerState{
		prefillURL:    *prefillURL,
		primaryDecode: *primaryURL,
		standbyDecode: *standbyURL,
		sloTTFTMs:     *sloMs,
		affinityTable: make(map[string]string),
	}

	client := &http.Client{Timeout: 45 * time.Second}
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.RLock()
		defer st.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"primaryDecode":    st.primaryDecode,
			"standbyDecode":    st.standbyDecode,
			"primaryCordoned":  st.primaryCordoned,
			"trackedSessions":  len(st.affinityTable),
			"failedTurnsTotal": st.failedTurnsTotal,
			"sloBreachesTotal": st.sloBreachesTotal,
		})
	})

	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		sessionID := r.Header.Get("X-Session-ID")
		if sessionID == "" {
			sessionID = fmt.Sprintf("anon-%d", time.Now().UnixNano())
		}

		st.mu.Lock()
		targetDecode, exists := st.affinityTable[sessionID]
		if !exists {
			if st.primaryCordoned {
				targetDecode = st.standbyDecode
			} else {
				targetDecode = st.primaryDecode
			}
			st.affinityTable[sessionID] = targetDecode
		}
		st.mu.Unlock()

		warmHit := false
		rackName := ""
		cacheResp, err := client.Get(fmt.Sprintf("%s/v1/cache/has?session_id=%s", targetDecode, sessionID))
		if err != nil || (cacheResp != nil && cacheResp.StatusCode >= 500) {
			if cacheResp != nil {
				_ = cacheResp.Body.Close()
			}
			// Abrupt eviction of primary RDU pool caught before endpoint slice removal:
			// surface the interrupted turn (HTTP 502) and swing future turns for this session to standby cold.
			if targetDecode == st.primaryDecode {
				st.mu.Lock()
				st.affinityTable[sessionID] = st.standbyDecode
				st.mu.Unlock()
			}
			st.recordFailure()
			http.Error(w, "upstream RDU decode endpoint unavailable during uncoordinated eviction", http.StatusBadGateway)
			return
		}

		var parsed struct {
			Cached bool   `json:"cached"`
			Rack   string `json:"rack"`
		}
		_ = json.NewDecoder(cacheResp.Body).Decode(&parsed)
		_ = cacheResp.Body.Close()
		warmHit = parsed.Cached
		rackName = parsed.Rack

		body, _ := json.Marshal(map[string]any{
			"sessionID": sessionID,
			"decodeURL": targetDecode,
			"rack":      rackName,
			"warmHit":   warmHit,
		})
		resp, err := client.Post(fmt.Sprintf("%s/v1/prefill", st.prefillURL), "application/json", bytes.NewReader(body))
		if err != nil || resp.StatusCode >= 400 {
			if resp != nil {
				_ = resp.Body.Close()
			}
			if targetDecode == st.primaryDecode {
				st.mu.Lock()
				st.affinityTable[sessionID] = st.standbyDecode
				st.mu.Unlock()
			}
			st.recordFailure()
			http.Error(w, "disaggregated NIXL stream interrupted during uncoordinated eviction", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()

		rawResp, err := io.ReadAll(resp.Body)
		if err != nil {
			st.recordFailure()
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}

		var prefillOut struct {
			TransferMode   string  `json:"transferMode"`
			EndToEndTTFTMs float64 `json:"endToEndTTFTMs"`
		}
		if json.Unmarshal(rawResp, &prefillOut) == nil {
			st.recordTurn(prefillOut.EndToEndTTFTMs, prefillOut.TransferMode == "warm-delta-kv")
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawResp)
	})

	mux.HandleFunc("/v1/admin/cordon", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		st.primaryCordoned = true
		st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"primaryCordoned": true})
	})

	mux.HandleFunc("/v1/admin/uncordon", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		st.primaryCordoned = false
		st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"primaryCordoned": false})
	})

	mux.HandleFunc("/v1/admin/reset", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		st.primaryCordoned = false
		st.affinityTable = make(map[string]string)
		st.recentTTFT = nil
		st.recentWarm = nil
		st.lastTTFTMs = 0
		st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"reset": true})
	})

	mux.HandleFunc("/v1/admin/cutover", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		moved := 0
		for sid, dest := range st.affinityTable {
			if dest == st.primaryDecode {
				st.affinityTable[sid] = st.standbyDecode
				moved++
			}
		}
		st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"switchedSessions": moved, "newTarget": st.standbyDecode})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.RLock()
		cp := make([]float64, len(st.recentTTFT))
		copy(cp, st.recentTTFT)
		warmHits := 0
		for _, ok := range st.recentWarm {
			if ok {
				warmHits++
			}
		}
		warmRatio := 0.0
		if len(st.recentWarm) > 0 {
			warmRatio = (float64(warmHits) / float64(len(st.recentWarm))) * 100.0
		}
		cordonedVal := 0.0
		if st.primaryCordoned {
			cordonedVal = 1.0
		}
		warmTot := float64(st.warmTurnsTotal)
		coldTot := float64(st.coldTurnsTotal)
		failTot := float64(st.failedTurnsTotal)
		breachTot := float64(st.sloBreachesTotal)
		lastMs := st.lastTTFTMs
		st.mu.RUnlock()

		sort.Float64s(cp)
		metrics.WriteText(w, []metrics.Gauge{
			{Name: "clave_router_ttft_p50_milliseconds", Help: "Rolling p50 Time-to-First-Token in ms", Value: pct(cp, 50)},
			{Name: "clave_router_ttft_p95_milliseconds", Help: "Rolling p95 Time-to-First-Token in ms", Value: pct(cp, 95)},
			{Name: "clave_router_ttft_p99_milliseconds", Help: "Rolling p99 Time-to-First-Token in ms", Value: pct(cp, 99)},
			{Name: "clave_router_ttft_last_milliseconds", Help: "Most recent turn Time-to-First-Token in ms", Value: lastMs},
			{Name: "clave_router_warm_hit_ratio_pct", Help: "Rolling percentage of turns hitting warm 0.46 GB retained KV cache", Value: warmRatio},
			{Name: "clave_router_primary_cordoned", Help: "Whether primary RDU decode pool is cordoned for progressive drain", Value: cordonedVal},
			{Name: "clave_router_turns_total", Help: "Cumulative completed turns by KV cache mode", Labels: map[string]string{"mode": "warm-delta"}, Value: warmTot},
			{Name: "clave_router_turns_total", Help: "Cumulative completed turns by KV cache mode", Labels: map[string]string{"mode": "cold-full"}, Value: coldTot},
			{Name: "clave_router_failed_turns_total", Help: "Cumulative interrupted / HTTP 502 turns", Value: failTot},
			{Name: "clave_router_slo_breaches_total", Help: "Cumulative turns exceeding TTFT SLO threshold", Value: breachTot},
		})
	})

	log.Printf("[dynamo-router] listening on %s (prefill=%s primary=%s standby=%s)", *listen, *prefillURL, *primaryURL, *standbyURL)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
