package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/disruption"
	"github.com/clave-io/clave/pkg/telemetry"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "inspect-metrics":
		runInspectMetrics(os.Args[2:])
	case "check":
		runCheck(os.Args[2:])
	case "init-cdb":
		runInitCDB(os.Args[2:])
	case "help", "--help", "-h":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`Clave CLI (/ˈklɑːveɪ/) — KV-Cache-Aware Disruption Controller for Kubernetes AI Inference

Commands:
  clave inspect-metrics   Scrape and parse a live vLLM, LMCache, or SGLang /metrics endpoint
  clave check             Evaluate whether a live pod endpoint can be safely evicted under a CacheDisruptionBudget
  clave init-cdb          Generate a production CacheDisruptionBudget YAML manifest

Examples:
  clave inspect-metrics --driver lmcache-vllm --url http://127.0.0.1:8000/metrics --kv-capacity 64Gi
  clave check --url http://127.0.0.1:8000/metrics --driver vllm --kv-capacity 80Gi --max-cold-eviction 4Gi --bandwidth-gbps 100 --budget 250ms
  clave init-cdb --name decode-pool-cdb --namespace ai-serving --app-label vllm-decode --driver lmcache-vllm`)
}

func runInspectMetrics(args []string) {
	fs := flag.NewFlagSet("inspect-metrics", flag.ExitOnError)
	url := fs.String("url", "http://127.0.0.1:8000/metrics", "Target OpenMetrics / Prometheus endpoint URL")
	driver := fs.String("driver", string(v1alpha1.DriverLMCacheVLLM), "Telemetry driver: vllm | lmcache | lmcache-vllm | sglang")
	kvCap := fs.String("kv-capacity", "64Gi", "Pod KV cache pool capacity (used for ratio-based engines like vLLM/SGLang)")
	jsonOut := fs.Bool("json", false, "Output JSON")
	_ = fs.Parse(args)

	capBytes, err := disruption.ParseQuantityBytes(*kvCap)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --kv-capacity: %v\n", err)
		os.Exit(1)
	}

	scraper := telemetry.NewScraper(5 * time.Second)
	snap, err := scraper.ScrapeEndpoint(context.Background(), *url, v1alpha1.TelemetrySpec{
		Driver:         v1alpha1.TelemetryDriver(*driver),
		KVPoolCapacity: *kvCap,
	}, capBytes)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error scraping %s: %v\n", *url, err)
		os.Exit(1)
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(snap)
		return
	}

	fmt.Printf("\n  Clave OpenMetrics Snapshot (%s)\n\n", snap.Endpoint)
	fmt.Printf("  %-26s %s\n", "Telemetry driver", snap.Driver)
	fmt.Printf("  %-26s %s (%.1f%% of pool)\n", "Pinned KV cache", disruption.FormatBytes(snap.PinnedKVBytes), snap.KVCacheUsageRatio*100)
	fmt.Printf("  %-26s %.1f%%\n", "Prefix cache hit ratio", snap.PrefixHitRatio*100)
	fmt.Printf("  %-26s %d running / %d queued\n\n", "In-flight requests", snap.ActiveRequests, snap.QueuedRequests)
}

func runCheck(args []string) {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	url := fs.String("url", "", "Optional live pod /metrics URL (omit to evaluate offline flags)")
	driver := fs.String("driver", string(v1alpha1.DriverLMCacheVLLM), "Telemetry driver: vllm | lmcache | lmcache-vllm | sglang")
	kvCap := fs.String("kv-capacity", "64Gi", "Pod KV pool capacity")
	pinnedKV := fs.String("pinned-kv", "60GB", "Offline pinned KV data size when --url is not supplied")
	activeReqs := fs.Int("active-requests", 12, "Offline running request count when --url is not supplied")
	maxCold := fs.String("max-cold-eviction", "4Gi", "CacheDisruptionBudget maxColdEvictionData")
	bwGbps := fs.Float64("bandwidth-gbps", 100.0, "Available inter-pool / metro link bandwidth (Gbps)")
	budget := fs.String("budget", "250ms", "Maximum KV transfer budget duration")
	distKm := fs.Float64("distance-km", 100.0, "Inter-site fiber distance (km)")
	_ = fs.Parse(args)

	var snap telemetry.PodSnapshot
	if *url != "" {
		capBytes, _ := disruption.ParseQuantityBytes(*kvCap)
		scraper := telemetry.NewScraper(5 * time.Second)
		var err error
		snap, err = scraper.ScrapeEndpoint(context.Background(), *url, v1alpha1.TelemetrySpec{
			Driver:         v1alpha1.TelemetryDriver(*driver),
			KVPoolCapacity: *kvCap,
		}, capBytes)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error scraping %s: %v\n", *url, err)
			os.Exit(1)
		}
	} else {
		b, err := disruption.ParseQuantityBytes(*pinnedKV)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid --pinned-kv: %v\n", err)
			os.Exit(1)
		}
		snap = telemetry.PodSnapshot{
			Driver:         v1alpha1.TelemetryDriver(*driver),
			PinnedKVBytes:  b,
			ActiveRequests: *activeReqs,
		}
	}

	cdb := v1alpha1.CacheDisruptionBudget{
		Metadata: v1alpha1.ObjectMeta{Name: "cli-preflight"},
		Spec: v1alpha1.CacheDisruptionBudgetSpec{
			Telemetry: v1alpha1.TelemetrySpec{Driver: v1alpha1.TelemetryDriver(*driver), KVPoolCapacity: *kvCap},
			Policy: v1alpha1.DisruptionPolicy{
				MaxColdEvictionData:        *maxCold,
				AvailableLinkBandwidthGbps: *bwGbps,
				MaxTransferBudget:          *budget,
				FiberDistanceKm:            *distKm,
			},
		},
	}

	verdict := disruption.EvaluatePodEviction(cdb, nil, nil, snap, nil)
	decision := "HOLD (DENY EVICTION)"
	if verdict.Allowed {
		decision = "ALLOW (SAFE TO EVICT)"
	}

	fmt.Printf("\n  Clave CacheDisruptionBudget Preflight\n\n")
	fmt.Printf("  %-27s %s\n", "Pinned KV state", disruption.FormatBytes(snap.PinnedKVBytes))
	fmt.Printf("  %-27s %s\n", "Effective eviction budget", disruption.FormatBytes(verdict.MaxAllowedBytes))
	fmt.Printf("  %-27s %d running / %d queued\n", "In-flight requests", snap.ActiveRequests, snap.QueuedRequests)
	if *bwGbps > 0 {
		fmt.Printf("  %-27s %.2fs @ %.0f Gbps (budget: %s)\n", "Projected wire transfer", verdict.ProjectedTransferSeconds, *bwGbps, *budget)
	}
	fmt.Printf("\n  %-27s %s\n", "Decision", decision)
	fmt.Printf("  %-27s %s\n\n", "Reason", verdict.Reason)
	if !verdict.Allowed {
		os.Exit(2)
	}
}

func runInitCDB(args []string) {
	fs := flag.NewFlagSet("init-cdb", flag.ExitOnError)
	name := fs.String("name", "decode-pool-cdb", "CacheDisruptionBudget resource name")
	ns := fs.String("namespace", "ai-serving", "Kubernetes namespace")
	appLabel := fs.String("app-label", "vllm-decode", "Value for app.kubernetes.io/name pod selector")
	driver := fs.String("driver", string(v1alpha1.DriverLMCacheVLLM), "Telemetry driver: vllm | lmcache | lmcache-vllm | sglang")
	port := fs.Int("port", 8000, "Pod Prometheus metrics port")
	kvCap := fs.String("kv-capacity", "64Gi", "Pod KV cache pool capacity")
	maxCold := fs.String("max-cold-eviction", "4Gi", "Maximum unmigrated KV cache allowed on immediate eviction")
	poolName := fs.String("inference-pool", "", "Optional Gateway API InferencePool name")
	_ = fs.Parse(args)

	poolBlock := ""
	if *poolName != "" {
		poolBlock = fmt.Sprintf(`  inferencePoolRef:
    apiGroup: inference.networking.k8s.io
    kind: InferencePool
    name: %s
`, *poolName)
	}

	fmt.Printf(`apiVersion: clave.io/v1alpha1
kind: CacheDisruptionBudget
metadata:
  name: %s
  namespace: %s
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: %s
%s  telemetry:
    driver: %s
    port: %d
    path: /metrics
    kvPoolCapacity: %s
  policy:
    maxColdEvictionData: %s
    availableLinkBandwidthGbps: 100
    maxTransferBudget: 250ms
    progressiveDrain:
      markPodDrainingLabel: clave.io/draining
      maxDrainDuration: 10m
      onTimeout: Allow
`, *name, *ns, *appLabel, poolBlock, *driver, *port, *kvCap, *maxCold)
}
