package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/clave-io/clave/api/v1alpha1"
)

const (
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

type WatchEnvelope struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

// WatchGoneError indicates HTTP 410 Gone when a watch resourceVersion is too old.
type WatchGoneError struct {
	Path string
}

func (e *WatchGoneError) Error() string {
	return fmt.Sprintf("watch %s resourceVersion expired (410 Gone)", e.Path)
}

// Client interacts with core Kubernetes resources (Nodes, Pods, Deployments, Events, Leases)
// and Clave CRDs (CacheDisruptionBudgets, NodeDrainOperations).
type Client struct {
	baseURL      string
	tokenFile    string
	staticToken  string
	restClient   *http.Client
	streamClient *http.Client
}

func NewClient(apiServer, bearerToken string, insecureSkipVerify bool) (*Client, error) {
	base := strings.TrimRight(apiServer, "/")
	tokenFile := ""
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecureSkipVerify}

	if base == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, fmt.Errorf("KUBERNETES_SERVICE_HOST not set and --api-server not provided")
		}
		base = fmt.Sprintf("https://%s:%s", host, port)
		tokenFile = inClusterTokenPath
		if caPEM, err := os.ReadFile(inClusterCAPath); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(caPEM) {
				tlsCfg.RootCAs = pool
			}
		}
	}

	tr := &http.Transport{TLSClientConfig: tlsCfg}
	return &Client{
		baseURL:      base,
		tokenFile:    tokenFile,
		staticToken:  bearerToken,
		restClient:   &http.Client{Transport: tr, Timeout: 15 * time.Second},
		streamClient: &http.Client{Transport: tr, Timeout: 0},
	}, nil
}

// NewClientWithHTTP constructs a Client backed by a custom *http.Client (ideal for deterministic socket-free unit tests).
func NewClientWithHTTP(baseURL string, hc *http.Client) *Client {
	return &Client{
		baseURL:      strings.TrimRight(baseURL, "/"),
		restClient:   hc,
		streamClient: hc,
	}
}

func (c *Client) doJSON(ctx context.Context, method, path, contentType string, reqBody any, out any) (int, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return 0, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, err
	}
	tok := c.staticToken
	if tok == "" && c.tokenFile != "" {
		if b, err := os.ReadFile(c.tokenFile); err == nil {
			tok = strings.TrimSpace(string(b))
		}
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	} else if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.restClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, fmt.Errorf("%s %s HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// ---------------- Core Nodes & Pods ----------------

func (c *Client) ListNodes(ctx context.Context) (*v1alpha1.CoreNodeList, error) {
	var list v1alpha1.CoreNodeList
	_, err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes", "", nil, &list)
	return &list, err
}

func (c *Client) GetNode(ctx context.Context, name string) (*v1alpha1.CoreNode, error) {
	var node v1alpha1.CoreNode
	_, err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(name), "", nil, &node)
	return &node, err
}

func (c *Client) GetPod(ctx context.Context, namespace, name string) (*v1alpha1.CorePod, error) {
	var pod v1alpha1.CorePod
	p := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(namespace), url.PathEscape(name))
	_, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &pod)
	return &pod, err
}

func (c *Client) ListPods(ctx context.Context, namespace string, matchLabels map[string]string) (*v1alpha1.CorePodList, error) {
	q := url.Values{}
	if len(matchLabels) > 0 {
		parts := make([]string, 0, len(matchLabels))
		for k, v := range matchLabels {
			parts = append(parts, fmt.Sprintf("%s=%s", k, v))
		}
		q.Set("labelSelector", strings.Join(parts, ","))
	}
	p := "/api/v1/pods"
	if namespace != "" {
		p = fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(namespace))
	}
	if encoded := q.Encode(); encoded != "" {
		p += "?" + encoded
	}
	var list v1alpha1.CorePodList
	_, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &list)
	return &list, err
}

// PatchPodLabels applies strategic/merge-patch label mutations to isolate a draining pod from InferencePool new-session admissions.
func (c *Client) PatchPodLabels(ctx context.Context, namespace, podName string, addLabels map[string]string, removeLabel string) error {
	labelsPatch := make(map[string]any)
	for k, v := range addLabels {
		if k != "" {
			labelsPatch[k] = v
		}
	}
	if removeLabel != "" {
		labelsPatch[removeLabel] = nil
	}
	if len(labelsPatch) == 0 {
		return nil
	}
	payload := map[string]any{
		"metadata": map[string]any{
			"labels": labelsPatch,
		},
	}
	p := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(namespace), url.PathEscape(podName))
	_, err := c.doJSON(ctx, http.MethodPatch, p, "application/merge-patch+json", payload, nil)
	return err
}

// PatchPodAnnotations sets or removes annotations on a Pod (e.g. toggling karpenter.sh/do-not-disrupt).
func (c *Client) PatchPodAnnotations(ctx context.Context, namespace, podName string, set map[string]string, removeKeys ...string) error {
	annPatch := make(map[string]any)
	for k, v := range set {
		if k != "" {
			annPatch[k] = v
		}
	}
	for _, k := range removeKeys {
		if k != "" {
			annPatch[k] = nil
		}
	}
	if len(annPatch) == 0 {
		return nil
	}
	payload := map[string]any{
		"metadata": map[string]any{
			"annotations": annPatch,
		},
	}
	p := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(namespace), url.PathEscape(podName))
	_, err := c.doJSON(ctx, http.MethodPatch, p, "application/merge-patch+json", payload, nil)
	return err
}

// EnsureDeploymentMinReplicas scales a standby Deployment up to minReplicas if currently scaled lower.
func (c *Client) EnsureDeploymentMinReplicas(ctx context.Context, namespace, deployName string, minReplicas int32) error {
	if deployName == "" || minReplicas <= 0 {
		return nil
	}
	p := fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s/scale", url.PathEscape(namespace), url.PathEscape(deployName))
	var scaleObj struct {
		APIVersion string              `json:"apiVersion"`
		Kind       string              `json:"kind"`
		Metadata   v1alpha1.ObjectMeta `json:"metadata"`
		Spec       struct {
			Replicas int32 `json:"replicas"`
		} `json:"spec"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &scaleObj); err != nil {
		return err
	}
	if scaleObj.Spec.Replicas >= minReplicas {
		return nil
	}
	scaleObj.Spec.Replicas = minReplicas
	_, err := c.doJSON(ctx, http.MethodPut, p, "application/json", scaleObj, nil)
	return err
}

// EmitEvent publishes a standard core/v1 Kubernetes Event visible in kubectl describe.
func (c *Client) EmitEvent(ctx context.Context, namespace, involvedKind, involvedName, eventType, reason, message string) {
	if namespace == "" {
		namespace = "default"
	}
	now := time.Now().UTC().Format(time.RFC3339)
	ev := map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata": map[string]any{
			"name":      fmt.Sprintf("%s.%x", involvedName, time.Now().UnixNano()),
			"namespace": namespace,
		},
		"involvedObject": map[string]any{
			"kind":      involvedKind,
			"namespace": namespace,
			"name":      involvedName,
		},
		"type":           eventType,
		"reason":         reason,
		"message":        message,
		"firstTimestamp": now,
		"lastTimestamp":  now,
		"count":          1,
		"source":         map[string]any{"component": "clave-controller"},
	}
	p := fmt.Sprintf("/api/v1/namespaces/%s/events", url.PathEscape(namespace))
	_, _ = c.doJSON(ctx, http.MethodPost, p, "application/json", ev, nil)
}

// ---------------- CacheDisruptionBudget & NodeDrainOperation CRDs ----------------

// ListCacheDisruptionBudgets lists CDBs in a specific namespace, or cluster-wide when namespace == "".
func (c *Client) ListCacheDisruptionBudgets(ctx context.Context, namespace string) (*v1alpha1.CacheDisruptionBudgetList, error) {
	p := "/apis/clave.io/v1alpha1/cachedisruptionbudgets"
	if namespace != "" {
		p = fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/cachedisruptionbudgets", url.PathEscape(namespace))
	}
	var list v1alpha1.CacheDisruptionBudgetList
	_, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &list)
	return &list, err
}

func (c *Client) UpdateCacheDisruptionBudgetStatus(ctx context.Context, namespace, name string, st v1alpha1.CacheDisruptionBudgetStatus) error {
	base := fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/cachedisruptionbudgets/%s", url.PathEscape(namespace), url.PathEscape(name))
	for attempt := 0; attempt < 3; attempt++ {
		var latest v1alpha1.CacheDisruptionBudget
		if _, err := c.doJSON(ctx, http.MethodGet, base, "", nil, &latest); err != nil {
			return err
		}
		st.ObservedGeneration = latest.Metadata.Generation
		latest.Status = st
		code, err := c.doJSON(ctx, http.MethodPut, base+"/status", "application/json", latest, nil)
		if code == http.StatusConflict {
			continue
		}
		return err
	}
	return fmt.Errorf("conflict updating CacheDisruptionBudget %s/%s status", namespace, name)
}

// ListNodeDrainOperations lists NDOs in a specific namespace, or cluster-wide when namespace == "".
func (c *Client) ListNodeDrainOperations(ctx context.Context, namespace string) (*v1alpha1.NodeDrainOperationList, error) {
	p := "/apis/clave.io/v1alpha1/nodedrainoperations"
	if namespace != "" {
		p = fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/nodedrainoperations", url.PathEscape(namespace))
	}
	var list v1alpha1.NodeDrainOperationList
	_, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &list)
	return &list, err
}

func (c *Client) GetNodeDrainOperation(ctx context.Context, namespace, name string) (*v1alpha1.NodeDrainOperation, error) {
	p := fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/nodedrainoperations/%s", url.PathEscape(namespace), url.PathEscape(name))
	var item v1alpha1.NodeDrainOperation
	_, err := c.doJSON(ctx, http.MethodGet, p, "", nil, &item)
	return &item, err
}

func (c *Client) CreateNodeDrainOperation(ctx context.Context, namespace string, op *v1alpha1.NodeDrainOperation) (*v1alpha1.NodeDrainOperation, error) {
	op.APIVersion = "clave.io/v1alpha1"
	op.Kind = "NodeDrainOperation"
	op.Metadata.Namespace = namespace
	p := fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/nodedrainoperations", url.PathEscape(namespace))
	var created v1alpha1.NodeDrainOperation
	code, err := c.doJSON(ctx, http.MethodPost, p, "application/json", op, &created)
	if code == http.StatusConflict {
		return c.GetNodeDrainOperation(ctx, namespace, op.Metadata.Name)
	}
	return &created, err
}

func (c *Client) DeleteNodeDrainOperation(ctx context.Context, namespace, name string) error {
	p := fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/nodedrainoperations/%s", url.PathEscape(namespace), url.PathEscape(name))
	code, err := c.doJSON(ctx, http.MethodDelete, p, "", nil, nil)
	if code == http.StatusNotFound {
		return nil
	}
	return err
}

func (c *Client) UpdateNodeDrainOperationStatus(ctx context.Context, namespace, name string, st v1alpha1.NodeDrainOperationStatus) (*v1alpha1.NodeDrainOperation, error) {
	base := fmt.Sprintf("/apis/clave.io/v1alpha1/namespaces/%s/nodedrainoperations/%s", url.PathEscape(namespace), url.PathEscape(name))
	for attempt := 0; attempt < 3; attempt++ {
		var latest v1alpha1.NodeDrainOperation
		if _, err := c.doJSON(ctx, http.MethodGet, base, "", nil, &latest); err != nil {
			return nil, err
		}
		latest.Status = st
		var updated v1alpha1.NodeDrainOperation
		code, err := c.doJSON(ctx, http.MethodPut, base+"/status", "application/json", latest, &updated)
		if code == http.StatusConflict {
			continue
		}
		return &updated, err
	}
	return nil, fmt.Errorf("conflict updating NodeDrainOperation %s/%s status", namespace, name)
}

// WatchStream opens a Kubernetes ?watch=true stream on an arbitrary API path (e.g., /api/v1/nodes).
func (c *Client) WatchStream(ctx context.Context, apiPath, resourceVersion string, onEvent func(WatchEnvelope)) error {
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("timeoutSeconds", "240")
	if resourceVersion != "" {
		q.Set("resourceVersion", resourceVersion)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s%s?%s", c.baseURL, apiPath, q.Encode()), nil)
	if err != nil {
		return err
	}
	tok := c.staticToken
	if tok == "" && c.tokenFile != "" {
		if b, err := os.ReadFile(c.tokenFile); err == nil {
			tok = strings.TrimSpace(string(b))
		}
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := c.streamClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusGone {
		return &WatchGoneError{Path: apiPath}
	}
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("watch %s HTTP %d: %s", apiPath, resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	dec := json.NewDecoder(resp.Body)
	for {
		var env WatchEnvelope
		if err := dec.Decode(&env); err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return nil
			}
			return err
		}
		if env.Type == "ERROR" {
			var statusObj struct {
				Code int `json:"code"`
			}
			if json.Unmarshal(env.Object, &statusObj) == nil && statusObj.Code == http.StatusGone {
				return &WatchGoneError{Path: apiPath}
			}
			return fmt.Errorf("watch %s returned ERROR event", apiPath)
		}
		if onEvent != nil {
			onEvent(env)
		}
	}
}

// WatchNodes maintains a resilient resourceVersion-tracked Kubernetes Node watch stream,
// re-listing automatically whenever resourceVersion is empty or expired (410 Gone).
func (c *Client) WatchNodes(ctx context.Context, onEvent func(v1alpha1.CoreNode)) error {
	lastRV := ""
	for ctx.Err() == nil {
		if lastRV == "" {
			list, err := c.ListNodes(ctx)
			if err != nil {
				return err
			}
			lastRV = list.Metadata.ResourceVersion
		}
		err := c.WatchStream(ctx, "/api/v1/nodes", lastRV, func(env WatchEnvelope) {
			var node v1alpha1.CoreNode
			if json.Unmarshal(env.Object, &node) == nil {
				if node.Metadata.ResourceVersion != "" {
					lastRV = node.Metadata.ResourceVersion
				}
				if onEvent != nil {
					onEvent(node)
				}
			}
		})
		if ctx.Err() != nil {
			return nil
		}
		if _, gone := err.(*WatchGoneError); gone {
			lastRV = ""
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}
