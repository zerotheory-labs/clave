package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
	"github.com/clave-io/clave/pkg/controller"
	"github.com/clave-io/clave/pkg/kube"
)

func defaultIdentity() string {
	if pod := os.Getenv("POD_NAME"); pod != "" {
		return pod
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return fmt.Sprintf("%s-%d", h, os.Getpid())
	}
	return fmt.Sprintf("clave-controller-%d", os.Getpid())
}

func defaultLeaseNamespace() string {
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	return "clave-system"
}

func main() {
	apiServer := flag.String("api-server", "", "Kubernetes API server URL (defaults to in-cluster ServiceAccount)")
	bearerToken := flag.String("bearer-token", "", "Optional Kubernetes API bearer token")
	insecureTLS := flag.Bool("insecure-skip-tls-verify", false, "Skip TLS verification when connecting to custom --api-server")
	watchNS := flag.String("watch-namespace", "", "Namespace watched for CacheDisruptionBudget resources (empty = all namespaces)")
	webhookListen := flag.String("webhook-listen", ":8443", "Validating Admission Webhook listen address")
	metricsListen := flag.String("metrics-listen", ":8082", "Prometheus metrics and healthz listen address")
	reconcileInterval := flag.Duration("reconcile-interval", 2*time.Second, "Reconciliation and OpenMetrics scrape interval")
	tlsCert := flag.String("tls-cert", "", "TLS certificate path for Kubernetes ValidatingWebhookConfiguration (auto-reloaded on rotation)")
	tlsKey := flag.String("tls-key", "", "TLS private key path for Kubernetes ValidatingWebhookConfiguration (auto-reloaded on rotation)")
	leaderElect := flag.Bool("leader-elect", false, "Enable coordination.k8s.io/v1 Lease leader election for HA deployments")
	leaseNS := flag.String("lease-namespace", defaultLeaseNamespace(), "Namespace for leader election Lease")
	leaseName := flag.String("lease-name", "clave-controller-leader", "Name of leader election Lease")
	leaseID := flag.String("lease-identity", defaultIdentity(), "Unique holder identity for leader election")
	enableDebugAdmin := flag.Bool("enable-debug-admin", false, "Expose /v1/admin/mode on metrics port (for E2E chaos testing only; disable in production)")
	flag.Parse()

	kcli, err := kube.NewClient(*apiServer, *bearerToken, *insecureTLS)
	if err != nil {
		log.Printf("[clave-controller] Kubernetes API not configured (%v); starting webhook/metrics server only", err)
	}

	mgr := controller.NewManager(kcli, *watchNS)
	triggerCh := make(chan struct{}, 16)
	mgr.OnTrigger = func() {
		select {
		case triggerCh <- struct{}{}:
		default:
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var elector *kube.LeaseElector
	if kcli != nil && *leaderElect {
		elector = kube.NewLeaseElector(kcli, *leaseNS, *leaseName, *leaseID)
		log.Printf("[clave-controller] HA Lease leader election enabled (lease=%s/%s identity=%s)", *leaseNS, *leaseName, *leaseID)
		go elector.Run(ctx)
	}

	isActiveLeader := func() bool {
		return elector == nil || elector.IsLeader()
	}

	// Start event-driven Node watch (with resourceVersion tracking) + periodic CacheDisruptionBudget OpenMetrics reconciliation loop.
	if kcli != nil {
		go func() {
			for ctx.Err() == nil {
				err := kcli.WatchNodes(ctx, func(_ v1alpha1.CoreNode) {
					mgr.OnTrigger()
				})
				if ctx.Err() == nil && err != nil {
					time.Sleep(2 * time.Second)
				}
			}
		}()

		go func() {
			ticker := time.NewTicker(*reconcileInterval)
			defer ticker.Stop()
			if isActiveLeader() {
				_ = mgr.ReconcileOnce(ctx)
			}
			for {
				select {
				case <-ctx.Done():
					return
				case <-triggerCh:
					if isActiveLeader() {
						_ = mgr.ReconcileOnce(ctx)
					}
				case <-ticker.C:
					if !isActiveLeader() {
						continue
					}
					if err := mgr.ReconcileOnce(ctx); err != nil {
						log.Printf("[clave-controller] reconcile warning: %v", err)
					}
				}
			}
		}()
	}

	webhookMux := http.NewServeMux()
	webhookMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	webhookMux.HandleFunc("/validate-eviction", mgr.HandleEvictionAdmission)

	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	metricsMux.HandleFunc("/metrics", mgr.HandleMetrics)
	if *enableDebugAdmin {
		log.Printf("[clave-controller] WARNING: --enable-debug-admin is active; exposing /v1/admin/mode on %s", *metricsListen)
		metricsMux.HandleFunc("/validate-eviction", mgr.HandleEvictionAdmission)
		metricsMux.HandleFunc("/v1/admin/mode", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Bypass bool `json:"bypass"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mgr.BypassWebhook.Store(req.Bypass)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"bypass": req.Bypass})
		})
	}

	go func() {
		log.Printf("[clave-controller] Prometheus metrics & health server listening on %s", *metricsListen)
		if err := http.ListenAndServe(*metricsListen, metricsMux); err != nil && err != http.ErrServerClosed {
			log.Fatalf("metrics server failed: %v", err)
		}
	}()

	srv := &http.Server{Addr: *webhookListen, Handler: webhookMux}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if elector != nil {
			_ = elector.Release(shutCtx)
		}
		_ = srv.Shutdown(shutCtx)
	}()

	scopeLabel := *watchNS
	if scopeLabel == "" {
		scopeLabel = "<all-namespaces>"
	}
	log.Printf("[clave-controller] guarding policy/v1 pods/eviction on %s (scope=%s)", *webhookListen, scopeLabel)
	if *tlsCert != "" && *tlsKey != "" {
		reloader, err := newCertReloader(*tlsCert, *tlsKey)
		if err != nil {
			log.Fatalf("failed to load initial webhook TLS certificate: %v", err)
		}
		srv.TLSConfig = &tls.Config{
			MinVersion:     tls.VersionTLS12,
			GetCertificate: reloader.GetCertificate,
		}
		if err := srv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
		return
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
