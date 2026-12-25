package kube

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
)

type LeaseSpec struct {
	HolderIdentity       string `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds int32  `json:"leaseDurationSeconds,omitempty"`
	AcquireTime          string `json:"acquireTime,omitempty"`
	RenewTime            string `json:"renewTime,omitempty"`
	LeaseTransitions     int32  `json:"leaseTransitions,omitempty"`
}

type Lease struct {
	APIVersion string              `json:"apiVersion"`
	Kind       string              `json:"kind"`
	Metadata   v1alpha1.ObjectMeta `json:"metadata"`
	Spec       LeaseSpec           `json:"spec"`
}

// LeaseElector coordinates HA active/standby leadership via coordination.k8s.io/v1 Lease objects.
// All webhook replicas continue serving /validate-eviction, while only the active leader runs
// background CacheDisruptionBudget and NodeDrainOperation state-machine mutations.
type LeaseElector struct {
	Client        *Client
	Namespace     string
	Name          string
	Identity      string
	LeaseDuration time.Duration
	RenewInterval time.Duration

	isLeader atomic.Bool
}

func NewLeaseElector(c *Client, namespace, name, identity string) *LeaseElector {
	if namespace == "" {
		namespace = "clave-system"
	}
	if name == "" {
		name = "clave-controller-leader"
	}
	return &LeaseElector{
		Client:        c,
		Namespace:     namespace,
		Name:          name,
		Identity:      identity,
		LeaseDuration: 15 * time.Second,
		RenewInterval: 5 * time.Second,
	}
}

func (l *LeaseElector) IsLeader() bool {
	return l.isLeader.Load()
}

func formatMicroTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000Z")
}

func parseMicroTime(raw string) (time.Time, error) {
	if t, err := time.Parse("2006-01-02T15:04:05.000000Z", raw); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339Nano, raw)
}

func (l *LeaseElector) TryAcquireOrRenew(ctx context.Context, now time.Time) (bool, error) {
	if l.Client == nil {
		l.isLeader.Store(false)
		return false, fmt.Errorf("nil kubernetes client")
	}
	durSec := int32(l.LeaseDuration.Seconds())
	if durSec <= 0 {
		durSec = 15
	}
	nowStr := formatMicroTime(now)

	itemPath := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases/%s",
		url.PathEscape(l.Namespace), url.PathEscape(l.Name))
	collPath := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases",
		url.PathEscape(l.Namespace))

	var current Lease
	code, err := l.Client.doJSON(ctx, http.MethodGet, itemPath, "", nil, &current)
	if err != nil {
		if code == http.StatusNotFound {
			fresh := Lease{
				APIVersion: "coordination.k8s.io/v1",
				Kind:       "Lease",
				Metadata:   v1alpha1.ObjectMeta{Name: l.Name, Namespace: l.Namespace},
				Spec: LeaseSpec{
					HolderIdentity:       l.Identity,
					LeaseDurationSeconds: durSec,
					AcquireTime:          nowStr,
					RenewTime:            nowStr,
					LeaseTransitions:     0,
				},
			}
			if _, createErr := l.Client.doJSON(ctx, http.MethodPost, collPath, "application/json", fresh, nil); createErr != nil {
				l.isLeader.Store(false)
				return false, createErr
			}
			l.isLeader.Store(true)
			return true, nil
		}
		l.isLeader.Store(false)
		return false, err
	}

	if current.Spec.HolderIdentity == l.Identity || current.Spec.HolderIdentity == "" {
		if current.Spec.AcquireTime == "" {
			current.Spec.AcquireTime = nowStr
		}
		current.Spec.HolderIdentity = l.Identity
		current.Spec.LeaseDurationSeconds = durSec
		current.Spec.RenewTime = nowStr
		if _, putErr := l.Client.doJSON(ctx, http.MethodPut, itemPath, "application/json", current, nil); putErr != nil {
			l.isLeader.Store(false)
			return false, putErr
		}
		l.isLeader.Store(true)
		return true, nil
	}

	// Check if existing holder's lease has expired.
	holdDur := time.Duration(current.Spec.LeaseDurationSeconds) * time.Second
	if holdDur <= 0 {
		holdDur = l.LeaseDuration
	}
	renewedAt, parseErr := parseMicroTime(current.Spec.RenewTime)
	if parseErr != nil || now.Sub(renewedAt) > holdDur {
		current.Spec.HolderIdentity = l.Identity
		current.Spec.LeaseDurationSeconds = durSec
		current.Spec.AcquireTime = nowStr
		current.Spec.RenewTime = nowStr
		current.Spec.LeaseTransitions++
		if _, putErr := l.Client.doJSON(ctx, http.MethodPut, itemPath, "application/json", current, nil); putErr != nil {
			l.isLeader.Store(false)
			return false, putErr
		}
		l.isLeader.Store(true)
		return true, nil
	}

	l.isLeader.Store(false)
	return false, nil
}

// Release voluntarily clears HolderIdentity when this replica is the active leader,
// allowing a standby replica to acquire leadership immediately on SIGTERM without waiting for LeaseDuration expiry.
func (l *LeaseElector) Release(ctx context.Context) error {
	wasLeader := l.isLeader.Swap(false)
	if !wasLeader || l.Client == nil {
		return nil
	}
	itemPath := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases/%s",
		url.PathEscape(l.Namespace), url.PathEscape(l.Name))
	var current Lease
	if _, err := l.Client.doJSON(ctx, http.MethodGet, itemPath, "", nil, &current); err != nil {
		return err
	}
	if current.Spec.HolderIdentity != l.Identity {
		return nil
	}
	current.Spec.HolderIdentity = ""
	_, err := l.Client.doJSON(ctx, http.MethodPut, itemPath, "application/json", current, nil)
	return err
}

func (l *LeaseElector) Run(ctx context.Context) {
	interval := l.RenewInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	_, _ = l.TryAcquireOrRenew(ctx, time.Now())
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = l.Release(relCtx)
			cancel()
			return
		case <-ticker.C:
			_, _ = l.TryAcquireOrRenew(ctx, time.Now())
		}
	}
}
