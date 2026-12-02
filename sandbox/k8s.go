package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	inClusterTokenPath     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	inClusterNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	annTaskID    = "artex.io/task-id"
	annScopeHash = "artex.io/scope-hash"
	labelTaskKey = "artex.task-key"

	defaultPodReadyTimeout = 120 * time.Second
	defaultWorkerCPULimit  = "2"
	defaultWorkerMemLimit  = "2Gi"
)

var (
	simpleK8sIDRE   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,34}[a-z0-9])?$`)
	nonDNSCharsRE   = regexp.MustCompile(`[^a-z0-9-]+`)
	exitCodeMsgRE   = regexp.MustCompile(`exit code (\d+)`)
	fatalWaitStates = map[string]bool{
		"ErrImagePull":               true,
		"ImagePullBackOff":           true,
		"InvalidImageName":           true,
		"CreateContainerConfigError": true,
		"CreateContainerError":       true,
		"CrashLoopBackOff":           true,
	}
)

// K8sConfig configures K8sBackend for Kubernetes / k3s clusters.
type K8sConfig struct {
	APIServerURL    string            // e.g. https://10.43.0.1:443 (auto-detected in-cluster when empty)
	BearerToken     string            // static bearer token (used in tests; when empty, TokenFile is read per request)
	TokenFile       string            // default /var/run/secrets/kubernetes.io/serviceaccount/token
	CAFile          string            // default /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
	TLSConfig       *tls.Config       // optional explicit TLS config (overrides CAFile)
	Namespace       string            // default from ARTEX_K8S_NAMESPACE, SA namespace file, or "artex"
	WorkerImage     string            // default artex-worker:local
	ProxyImage      string            // default artex-egress-proxy:local
	DataPVC         string            // PVC storing tasks/<id> and egress-audit/<id> (empty uses emptyDir)
	WorkspaceRoot   string            // runner local path for /app/data/tasks (optional directory prep)
	AuditRoot       string            // runner local path for /app/data/egress-audit
	NodeSelector    map[string]string // optional nodeSelector (e.g. kubernetes.io/arch=amd64 for Z640)
	ImagePullPolicy string            // IfNotPresent (default), Always, Never
	PodReadyTimeout time.Duration     // max wait for worker/proxy Pod readiness (default 120s)
	WorkerCPULimit  string            // default "2"
	WorkerMemLimit  string            // default "2Gi"
	PollInterval    time.Duration     // readiness/delete poll interval (default 200ms)
}

// ParseNodeSelector parses a comma-separated "k1=v1,k2=v2" string into a map.
func ParseNodeSelector(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("invalid node selector entry %q (want key=value)", part)
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

type k8sTaskResources struct {
	taskID     string
	key        string
	workerPod  string
	proxyPod   string
	proxySvc   string
	netPolName string
	clusterIP  string
	scopeHash  string
	cleanupMu  sync.Mutex
}

// K8sBackend implements Backend natively against the Kubernetes / k3s API server
// without requiring Docker or privileged DinD containers.
type K8sBackend struct {
	cfg       K8sConfig
	http      *http.Client
	tlsConfig *tls.Config
	mu        sync.Mutex
	tasks     map[string]*k8sTaskResources
}

// NewK8sBackend constructs a Kubernetes sandbox backend from cfg and in-cluster defaults.
func NewK8sBackend(cfg K8sConfig) (*K8sBackend, error) {
	if strings.TrimSpace(cfg.APIServerURL) == "" {
		host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
		port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
		if host == "" {
			return nil, errors.New("KUBERNETES_SERVICE_HOST is not set and APIServerURL is empty")
		}
		if port == "" {
			port = "443"
		}
		cfg.APIServerURL = "https://" + net.JoinHostPort(host, port)
	}
	cfg.APIServerURL = strings.TrimRight(strings.TrimSpace(cfg.APIServerURL), "/")

	if cfg.TokenFile == "" && cfg.BearerToken == "" {
		cfg.TokenFile = inClusterTokenPath
	}
	if cfg.CAFile == "" && cfg.TLSConfig == nil {
		cfg.CAFile = inClusterCAPath
	}
	if strings.TrimSpace(cfg.Namespace) == "" {
		if raw, err := os.ReadFile(inClusterNamespacePath); err == nil && strings.TrimSpace(string(raw)) != "" {
			cfg.Namespace = strings.TrimSpace(string(raw))
		} else {
			cfg.Namespace = DefaultK8sNamespace
		}
	}
	if cfg.WorkerImage == "" {
		cfg.WorkerImage = DefaultWorkerImage
	}
	if cfg.ProxyImage == "" {
		cfg.ProxyImage = DefaultProxyImage
	}
	if cfg.WorkspaceRoot == "" {
		cfg.WorkspaceRoot = DefaultWorkspaceRoot
	}
	if cfg.AuditRoot == "" {
		cfg.AuditRoot = DefaultAuditRoot
	}
	if cfg.ImagePullPolicy == "" {
		cfg.ImagePullPolicy = DefaultImagePullPolicy
	}
	if cfg.PodReadyTimeout <= 0 {
		cfg.PodReadyTimeout = defaultPodReadyTimeout
	}
	if cfg.WorkerCPULimit == "" {
		cfg.WorkerCPULimit = defaultWorkerCPULimit
	}
	if cfg.WorkerMemLimit == "" {
		cfg.WorkerMemLimit = defaultWorkerMemLimit
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 200 * time.Millisecond
	}

	tlsCfg := cfg.TLSConfig
	if tlsCfg == nil && strings.HasPrefix(cfg.APIServerURL, "https://") {
		pool := x509.NewCertPool()
		caBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read kubernetes CA file %s: %w", cfg.CAFile, err)
		}
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("parse kubernetes CA PEM %s: no certificates found", cfg.CAFile)
		}
		tlsCfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
		}
	}

	tr := &http.Transport{
		Proxy:           nil,
		TLSClientConfig: tlsCfg,
	}
	return &K8sBackend{
		cfg:       cfg,
		http:      &http.Client{Transport: tr},
		tlsConfig: tlsCfg,
		tasks:     make(map[string]*k8sTaskResources),
	}, nil
}

func (b *K8sBackend) bearerToken() (string, error) {
	if b.cfg.BearerToken != "" {
		return b.cfg.BearerToken, nil
	}
	if b.cfg.TokenFile == "" {
		return "", nil
	}
	raw, err := os.ReadFile(b.cfg.TokenFile)
	if err != nil {
		return "", fmt.Errorf("read serviceaccount token: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

func (b *K8sBackend) k8sDo(ctx context.Context, method, apiPath string, body any) (*http.Response, error) {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.cfg.APIServerURL+apiPath, r)
	if err != nil {
		return nil, err
	}
	tok, err := b.bearerToken()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDockerUnavailable, err)
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDockerUnavailable, err)
	}
	return resp, nil
}

// k8sTaskKey derives a collision-free RFC 1123 DNS label suffix from taskID.
// Standard lowercase alphanumeric task IDs ("1", "42", "task-7") stay verbatim;
// mixed-case, dotted, underscored, or long IDs get an 8-hex SHA-256 suffix.
func k8sTaskKey(taskID string) string {
	if simpleK8sIDRE.MatchString(taskID) {
		return taskID
	}
	clean := nonDNSCharsRE.ReplaceAllString(strings.ToLower(taskID), "-")
	clean = strings.Trim(clean, "-")
	if len(clean) > 24 {
		clean = strings.TrimRight(clean[:24], "-")
	}
	sum := sha256.Sum256([]byte(taskID))
	suf := hex.EncodeToString(sum[:4])
	if clean == "" {
		return "t-" + suf
	}
	return clean + "-" + suf
}

func newTaskResources(taskID string) *k8sTaskResources {
	key := k8sTaskKey(taskID)
	return &k8sTaskResources{
		taskID:     taskID,
		key:        key,
		workerPod:  "artex-worker-" + key,
		proxyPod:   "artex-egress-" + key,
		proxySvc:   "artex-egress-" + key,
		netPolName: "artex-netpol-" + key,
	}
}

func (b *K8sBackend) nsPath(sub string) string {
	return "/api/v1/namespaces/" + url.PathEscape(b.cfg.Namespace) + sub
}

func (b *K8sBackend) netPolPath(sub string) string {
	return "/apis/networking.k8s.io/v1/namespaces/" + url.PathEscape(b.cfg.Namespace) + sub
}

// Ping verifies the Kubernetes API server and namespace RBAC permissions are healthy.
func (b *K8sBackend) Ping(ctx context.Context) error {
	resp, err := b.k8sDo(ctx, http.MethodGet, b.nsPath("/pods?limit=1"), nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("%w: k8s ping HTTP %d: %s", ErrDockerUnavailable, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

// WorkerCount returns the number of tracked active tasks.
func (b *K8sBackend) WorkerCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.tasks)
}

// Recover discovers runner-managed worker and egress-proxy Pods in the namespace on startup.
func (b *K8sBackend) Recover(ctx context.Context) (int, error) {
	sel := url.QueryEscape(LabelManagedBy + "=" + ManagedByRunner)
	resp, err := b.k8sDo(ctx, http.MethodGet, b.nsPath("/pods?labelSelector="+sel), nil)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, fmt.Errorf("%w: list pods HTTP %d: %s", ErrDockerUnavailable, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string            `json:"name"`
				Labels            map[string]string `json:"labels"`
				Annotations       map[string]string `json:"annotations"`
				DeletionTimestamp string            `json:"deletionTimestamp"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return 0, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	for _, item := range list.Items {
		if item.Metadata.DeletionTimestamp != "" {
			continue
		}
		if item.Metadata.Labels[LabelManagedBy] != ManagedByRunner {
			continue
		}
		tid := item.Metadata.Annotations[annTaskID]
		if tid == "" {
			tid = item.Metadata.Labels[LabelTask]
		}
		if ValidateTaskID(tid) != nil {
			continue
		}
		tr := b.tasks[tid]
		if tr == nil {
			tr = newTaskResources(tid)
			b.tasks[tid] = tr
		}
		switch item.Metadata.Labels[LabelComponent] {
		case ComponentWorker:
			tr.workerPod = item.Metadata.Name
		case ComponentProxy:
			tr.proxyPod = item.Metadata.Name
			if sh, ok := item.Metadata.Annotations[annScopeHash]; ok {
				tr.scopeHash = sh
			}
		}
	}
	return len(b.tasks), nil
}

func (b *K8sBackend) prepareTaskDirs(taskID string) {
	// Only create the task workspace dir if the panel has not created it yet:
	// when created by the panel, /app/data/tasks/<id> is root:root 0755 with
	// group-writable run subdirectories (main/, i1/, ...), which IsolationSelfTest requires.
	if b.cfg.WorkspaceRoot != "" {
		localDir := filepath.Join(b.cfg.WorkspaceRoot, taskID)
		if _, err := os.Lstat(localDir); errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(localDir, 0o775); mkErr == nil {
				_ = os.Chown(localDir, WorkerUID, WorkerGID)
			}
		}
	}
	if b.cfg.AuditRoot != "" {
		localAudit := filepath.Join(b.cfg.AuditRoot, taskID)
		if err := os.MkdirAll(localAudit, 0o775); err != nil {
			log.Printf("[runner/k8s] mkdir audit %s: %v", localAudit, err)
		} else {
			_ = os.Chown(localAudit, WorkerUID, WorkerGID)
		}
	}
}

func (b *K8sBackend) ensureNetworkPolicy(ctx context.Context, tr *k8sTaskResources) error {
	getResp, err := b.k8sDo(ctx, http.MethodGet, b.netPolPath("/networkpolicies/"+url.PathEscape(tr.netPolName)), nil)
	if err != nil {
		return err
	}
	if getResp.StatusCode == http.StatusOK {
		var existing struct {
			Metadata struct {
				Labels      map[string]string `json:"labels"`
				Annotations map[string]string `json:"annotations"`
			} `json:"metadata"`
		}
		derr := json.NewDecoder(getResp.Body).Decode(&existing)
		getResp.Body.Close()
		if derr != nil {
			return fmt.Errorf("decode networkpolicy %s: %w", tr.netPolName, derr)
		}
		if existing.Metadata.Labels[LabelManagedBy] != ManagedByRunner || existing.Metadata.Annotations[annTaskID] != tr.taskID {
			return fmt.Errorf("existing networkpolicy %s has untrusted metadata (refusing to attach worker)", tr.netPolName)
		}
		return nil
	}
	getResp.Body.Close()

	spec := map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      tr.netPolName,
			"namespace": b.cfg.Namespace,
			"labels": map[string]string{
				LabelManagedBy: ManagedByRunner,
				labelTaskKey:   tr.key,
			},
			"annotations": map[string]string{
				annTaskID: tr.taskID,
			},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{
				"matchLabels": map[string]string{
					LabelManagedBy: ManagedByRunner,
					LabelComponent: ComponentWorker,
					labelTaskKey:   tr.key,
				},
			},
			"policyTypes": []string{"Ingress", "Egress"},
			"ingress":     []any{},
			"egress": []any{
				map[string]any{
					"to": []any{
						map[string]any{
							"podSelector": map[string]any{
								"matchLabels": map[string]string{
									LabelManagedBy: ManagedByRunner,
									LabelComponent: ComponentProxy,
									labelTaskKey:   tr.key,
								},
							},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "TCP", "port": DefaultProxyPort},
						map[string]any{"protocol": "TCP", "port": DefaultSocksPort},
					},
				},
			},
		},
	}
	cresp, err := b.k8sDo(ctx, http.MethodPost, b.netPolPath("/networkpolicies"), spec)
	if err != nil {
		return err
	}
	defer cresp.Body.Close()
	if cresp.StatusCode >= 300 && cresp.StatusCode != http.StatusConflict {
		raw, _ := io.ReadAll(io.LimitReader(cresp.Body, 4096))
		return fmt.Errorf("create networkpolicy %s: HTTP %d: %s", tr.netPolName, cresp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (b *K8sBackend) ensureProxyService(ctx context.Context, tr *k8sTaskResources) (string, error) {
	getSvc := func() (string, int, error) {
		resp, err := b.k8sDo(ctx, http.MethodGet, b.nsPath("/services/"+url.PathEscape(tr.proxySvc)), nil)
		if err != nil {
			return "", 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", resp.StatusCode, nil
		}
		var svc struct {
			Metadata struct {
				Labels      map[string]string `json:"labels"`
				Annotations map[string]string `json:"annotations"`
			} `json:"metadata"`
			Spec struct {
				ClusterIP string `json:"clusterIP"`
			} `json:"spec"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&svc); err != nil {
			return "", http.StatusOK, err
		}
		if svc.Metadata.Labels[LabelManagedBy] != ManagedByRunner || svc.Metadata.Annotations[annTaskID] != tr.taskID {
			return "", http.StatusOK, fmt.Errorf("existing service %s has untrusted metadata", tr.proxySvc)
		}
		if svc.Spec.ClusterIP == "" || svc.Spec.ClusterIP == "None" {
			return "", http.StatusOK, fmt.Errorf("service %s has no ClusterIP", tr.proxySvc)
		}
		return svc.Spec.ClusterIP, http.StatusOK, nil
	}

	if ip, code, err := getSvc(); err != nil || code == http.StatusOK {
		return ip, err
	}

	spec := map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":      tr.proxySvc,
			"namespace": b.cfg.Namespace,
			"labels": map[string]string{
				LabelManagedBy: ManagedByRunner,
				LabelComponent: ComponentProxy,
				labelTaskKey:   tr.key,
			},
			"annotations": map[string]string{
				annTaskID: tr.taskID,
			},
		},
		"spec": map[string]any{
			"selector": map[string]string{
				LabelManagedBy: ManagedByRunner,
				LabelComponent: ComponentProxy,
				labelTaskKey:   tr.key,
			},
			"ports": []any{
				map[string]any{"name": "http-proxy", "protocol": "TCP", "port": DefaultProxyPort, "targetPort": DefaultProxyPort},
				map[string]any{"name": "socks-proxy", "protocol": "TCP", "port": DefaultSocksPort, "targetPort": DefaultSocksPort},
			},
		},
	}
	cresp, err := b.k8sDo(ctx, http.MethodPost, b.nsPath("/services"), spec)
	if err != nil {
		return "", err
	}
	if cresp.StatusCode == http.StatusConflict {
		cresp.Body.Close()
		ip, _, gerr := getSvc()
		return ip, gerr
	}
	defer cresp.Body.Close()
	if cresp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(cresp.Body, 4096))
		return "", fmt.Errorf("create service %s: HTTP %d: %s", tr.proxySvc, cresp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var created struct {
		Spec struct {
			ClusterIP string `json:"clusterIP"`
		} `json:"spec"`
	}
	if err := json.NewDecoder(cresp.Body).Decode(&created); err != nil {
		return "", err
	}
	if created.Spec.ClusterIP == "" {
		ip, _, gerr := getSvc()
		return ip, gerr
	}
	return created.Spec.ClusterIP, nil
}

type k8sPodStatusView struct {
	Metadata struct {
		Labels            map[string]string `json:"labels"`
		Annotations       map[string]string `json:"annotations"`
		DeletionTimestamp string            `json:"deletionTimestamp"`
	} `json:"metadata"`
	Status struct {
		Phase      string `json:"phase"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			Name  string `json:"name"`
			Ready bool   `json:"ready"`
			State struct {
				Waiting *struct {
					Reason  string `json:"reason"`
					Message string `json:"message"`
				} `json:"waiting"`
				Terminated *struct {
					ExitCode int    `json:"exitCode"`
					Reason   string `json:"reason"`
					Message  string `json:"message"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func podIsReady(p *k8sPodStatusView) bool {
	if p == nil || p.Metadata.DeletionTimestamp != "" || p.Status.Phase != "Running" {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" && c.Status == "True" {
			return true
		}
	}
	if len(p.Status.ContainerStatuses) > 0 {
		allReady := true
		for _, cs := range p.Status.ContainerStatuses {
			if !cs.Ready {
				allReady = false
				break
			}
		}
		return allReady
	}
	return false
}

func (b *K8sBackend) inspectPod(ctx context.Context, name string) (*k8sPodStatusView, int, error) {
	resp, err := b.k8sDo(ctx, http.MethodGet, b.nsPath("/pods/"+url.PathEscape(name)), nil)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, http.StatusNotFound, nil
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, resp.StatusCode, fmt.Errorf("get pod %s: HTTP %d: %s", name, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var pv k8sPodStatusView
	if err := json.NewDecoder(resp.Body).Decode(&pv); err != nil {
		return nil, http.StatusOK, err
	}
	return &pv, http.StatusOK, nil
}

func (b *K8sBackend) waitPodReady(ctx context.Context, name, taskID string) error {
	wctx, cancel := context.WithTimeout(ctx, b.cfg.PodReadyTimeout)
	defer cancel()
	for {
		pv, code, err := b.inspectPod(wctx, name)
		if err != nil {
			return err
		}
		if code == http.StatusNotFound {
			return fmt.Errorf("pod %s disappeared while waiting for readiness", name)
		}
		if pv.Metadata.Labels[LabelManagedBy] != ManagedByRunner || pv.Metadata.Annotations[annTaskID] != taskID {
			return fmt.Errorf("pod %s has untrusted metadata", name)
		}
		if podIsReady(pv) {
			return nil
		}
		if pv.Status.Phase == "Failed" || pv.Status.Phase == "Succeeded" {
			return fmt.Errorf("pod %s entered terminal phase %s", name, pv.Status.Phase)
		}
		for _, cs := range pv.Status.ContainerStatuses {
			if cs.State.Waiting != nil && fatalWaitStates[cs.State.Waiting.Reason] {
				return fmt.Errorf("pod %s container %s failed (%s): %s", name, cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
			}
		}
		select {
		case <-wctx.Done():
			return fmt.Errorf("timed out waiting for pod %s to become ready: %w", name, wctx.Err())
		case <-time.After(b.cfg.PollInterval):
		}
	}
}

func (b *K8sBackend) deletePodAndWait(ctx context.Context, name string) error {
	if name == "" {
		return nil
	}
	delOpts := map[string]any{
		"apiVersion":         "v1",
		"kind":               "DeleteOptions",
		"gracePeriodSeconds": 0,
		"propagationPolicy":  "Background",
	}
	resp, err := b.k8sDo(ctx, http.MethodDelete, b.nsPath("/pods/"+url.PathEscape(name)+"?gracePeriodSeconds=0"), delOpts)
	if err != nil {
		return fmt.Errorf("delete pod %s: %w", name, err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("delete pod %s: HTTP %d", name, resp.StatusCode)
	}
	for {
		_, code, err := b.inspectPod(ctx, name)
		if err != nil {
			return err
		}
		if code == http.StatusNotFound {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for pod %s deletion: %w", name, ctx.Err())
		case <-time.After(b.cfg.PollInterval):
		}
	}
}

func (b *K8sBackend) deleteResourceIgnore404(ctx context.Context, apiPath string) error {
	resp, err := b.k8sDo(ctx, http.MethodDelete, apiPath, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("DELETE %s: HTTP %d: %s", apiPath, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (b *K8sBackend) buildProxyPodSpec(tr *k8sTaskResources, scopeDomains, scopeCIDRs []string, sh string) map[string]any {
	auditVol := map[string]any{"name": "audit", "emptyDir": map[string]any{}}
	auditMount := map[string]any{"name": "audit", "mountPath": "/audit"}
	if b.cfg.DataPVC != "" {
		auditVol = map[string]any{
			"name": "audit",
			"persistentVolumeClaim": map[string]any{
				"claimName": b.cfg.DataPVC,
			},
		}
		auditMount["subPath"] = "egress-audit/" + tr.taskID
	}

	podSpec := map[string]any{
		"automountServiceAccountToken": false,
		"enableServiceLinks":           false,
		"restartPolicy":                "Always",
		"securityContext": map[string]any{
			"runAsNonRoot": true,
			"runAsUser":    WorkerUID,
			"runAsGroup":   WorkerGID,
			"seccompProfile": map[string]any{
				"type": "RuntimeDefault",
			},
		},
		"volumes": []any{auditVol},
		"containers": []any{
			map[string]any{
				"name":            "egress-proxy",
				"image":           b.cfg.ProxyImage,
				"imagePullPolicy": b.cfg.ImagePullPolicy,
				"env": []any{
					map[string]any{"name": "ARTEX_TASK_ID", "value": tr.taskID},
					map[string]any{"name": "ARTEX_SCOPE_DOMAINS", "value": strings.Join(scopeDomains, ",")},
					map[string]any{"name": "ARTEX_SCOPE_CIDRS", "value": strings.Join(scopeCIDRs, ",")},
					map[string]any{"name": "ARTEX_PROXY_PORT", "value": strconv.Itoa(DefaultProxyPort)},
					map[string]any{"name": "ARTEX_SOCKS_PORT", "value": strconv.Itoa(DefaultSocksPort)},
					map[string]any{"name": "ARTEX_EGRESS_LOG_PATH", "value": "/audit/egress.jsonl"},
				},
				"ports": []any{
					map[string]any{"containerPort": DefaultProxyPort, "protocol": "TCP"},
					map[string]any{"containerPort": DefaultSocksPort, "protocol": "TCP"},
				},
				"readinessProbe": map[string]any{
					"tcpSocket":           map[string]any{"port": DefaultProxyPort},
					"initialDelaySeconds": 0,
					"periodSeconds":       1,
				},
				"resources": map[string]any{
					"requests": map[string]any{"cpu": "50m", "memory": "64Mi"},
					"limits":   map[string]any{"cpu": "500m", "memory": "256Mi"},
				},
				"securityContext": map[string]any{
					"allowPrivilegeEscalation": false,
					"readOnlyRootFilesystem":   true,
					"capabilities":             map[string]any{"drop": []string{"ALL"}},
				},
				"volumeMounts": []any{auditMount},
			},
		},
	}
	if len(b.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = b.cfg.NodeSelector
	}

	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      tr.proxyPod,
			"namespace": b.cfg.Namespace,
			"labels": map[string]string{
				LabelManagedBy: ManagedByRunner,
				LabelComponent: ComponentProxy,
				labelTaskKey:   tr.key,
			},
			"annotations": map[string]string{
				annTaskID:    tr.taskID,
				annScopeHash: sh,
			},
		},
		"spec": podSpec,
	}
}

func (b *K8sBackend) buildWorkerPodSpec(tr *k8sTaskResources, clusterIP string) map[string]any {
	proxyHost := net.JoinHostPort(clusterIP, strconv.Itoa(DefaultProxyPort))
	socksHost := net.JoinHostPort(clusterIP, strconv.Itoa(DefaultSocksPort))
	proxyURL := "http://" + proxyHost
	socksURL := "socks5h://" + socksHost

	wsVol := map[string]any{"name": "workspace", "emptyDir": map[string]any{}}
	wsMount := map[string]any{"name": "workspace", "mountPath": "/workspace"}
	if b.cfg.DataPVC != "" {
		wsVol = map[string]any{
			"name": "workspace",
			"persistentVolumeClaim": map[string]any{
				"claimName": b.cfg.DataPVC,
			},
		}
		wsMount["subPath"] = "tasks/" + tr.taskID
	}

	podSpec := map[string]any{
		"automountServiceAccountToken": false,
		"enableServiceLinks":           false,
		"restartPolicy":                "Always",
		"securityContext": map[string]any{
			"runAsNonRoot": true,
			"runAsUser":    WorkerUID,
			"runAsGroup":   WorkerGID,
			"seccompProfile": map[string]any{
				"type": "RuntimeDefault",
			},
		},
		"volumes": []any{
			wsVol,
			map[string]any{"name": "tmp", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": "512Mi"}},
			map[string]any{"name": "home-exec", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": "128Mi"}},
		},
		"containers": []any{
			map[string]any{
				"name":            "worker",
				"image":           b.cfg.WorkerImage,
				"imagePullPolicy": b.cfg.ImagePullPolicy,
				"command":         []string{"/usr/local/bin/artex-exec-wrap", "--init"},
				"workingDir":      "/workspace",
				"env": []any{
					map[string]any{"name": "PATH", "value": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
					map[string]any{"name": "HOME", "value": "/home/exec"},
					map[string]any{"name": "LANG", "value": "C.UTF-8"},
					map[string]any{"name": "TERM", "value": "xterm"},
					map[string]any{"name": "HTTP_PROXY", "value": proxyURL},
					map[string]any{"name": "HTTPS_PROXY", "value": proxyURL},
					map[string]any{"name": "ALL_PROXY", "value": socksURL},
					map[string]any{"name": "NO_PROXY", "value": "localhost,127.0.0.1"},
					map[string]any{"name": "http_proxy", "value": proxyURL},
					map[string]any{"name": "https_proxy", "value": proxyURL},
					map[string]any{"name": "all_proxy", "value": socksURL},
					map[string]any{"name": "no_proxy", "value": "localhost,127.0.0.1"},
				},
				"resources": map[string]any{
					"requests": map[string]any{"cpu": "100m", "memory": "256Mi"},
					"limits":   map[string]any{"cpu": b.cfg.WorkerCPULimit, "memory": b.cfg.WorkerMemLimit},
				},
				"securityContext": map[string]any{
					"allowPrivilegeEscalation": false,
					"readOnlyRootFilesystem":   true,
					"capabilities":             map[string]any{"drop": []string{"ALL"}},
				},
				"volumeMounts": []any{
					wsMount,
					map[string]any{"name": "tmp", "mountPath": "/tmp"},
					map[string]any{"name": "home-exec", "mountPath": "/home/exec"},
				},
			},
		},
	}
	if len(b.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = b.cfg.NodeSelector
	}

	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      tr.workerPod,
			"namespace": b.cfg.Namespace,
			"labels": map[string]string{
				LabelManagedBy: ManagedByRunner,
				LabelComponent: ComponentWorker,
				labelTaskKey:   tr.key,
			},
			"annotations": map[string]string{
				annTaskID: tr.taskID,
			},
		},
		"spec": podSpec,
	}
}

func (b *K8sBackend) createPodAndWait(ctx context.Context, name, taskID string, spec map[string]any) error {
	resp, err := b.k8sDo(ctx, http.MethodPost, b.nsPath("/pods"), spec)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("create pod %s: HTTP %d", name, resp.StatusCode)
	}
	return b.waitPodReady(ctx, name, taskID)
}

func (b *K8sBackend) ensureTask(ctx context.Context, taskID string, scopeDomains, scopeCIDRs []string) (*k8sTaskResources, error) {
	b.mu.Lock()
	tr := b.tasks[taskID]
	if tr == nil {
		tr = newTaskResources(taskID)
		b.tasks[taskID] = tr
	}
	b.mu.Unlock()

	tr.cleanupMu.Lock()
	defer tr.cleanupMu.Unlock()

	b.mu.Lock()
	current := b.tasks[taskID] == tr
	b.mu.Unlock()
	if !current {
		return nil, fmt.Errorf("%w: task %s was deleted", ErrNotFound, taskID)
	}

	b.prepareTaskDirs(taskID)

	// 1. Fail-closed NetworkPolicy MUST exist before any worker Pod starts.
	if err := b.ensureNetworkPolicy(ctx, tr); err != nil {
		return nil, err
	}

	// 2. Stable ClusterIP Service for the task's egress-proxy.
	clusterIP, err := b.ensureProxyService(ctx, tr)
	if err != nil {
		return nil, err
	}
	tr.clusterIP = clusterIP

	// 3. Reconcile egress-proxy Pod (recreate when missing, unhealthy, or scope changed).
	sh := scopeFingerprint(scopeDomains, scopeCIDRs)
	proxyPV, proxyCode, err := b.inspectPod(ctx, tr.proxyPod)
	if err != nil {
		return nil, err
	}
	needRecreateProxy := proxyCode == http.StatusNotFound ||
		!podIsReady(proxyPV) ||
		proxyPV.Metadata.Annotations[annScopeHash] != sh
	if needRecreateProxy {
		if proxyCode != http.StatusNotFound {
			if err := b.deletePodAndWait(ctx, tr.proxyPod); err != nil {
				return nil, err
			}
		}
		if err := b.createPodAndWait(ctx, tr.proxyPod, taskID, b.buildProxyPodSpec(tr, scopeDomains, scopeCIDRs, sh)); err != nil {
			return nil, err
		}
	}
	tr.scopeHash = sh

	// 4. Reconcile worker Pod.
	workerPV, workerCode, err := b.inspectPod(ctx, tr.workerPod)
	if err != nil {
		return nil, err
	}
	if workerCode == http.StatusNotFound || !podIsReady(workerPV) {
		if workerCode != http.StatusNotFound {
			if err := b.deletePodAndWait(ctx, tr.workerPod); err != nil {
				return nil, err
			}
		}
		if err := b.createPodAndWait(ctx, tr.workerPod, taskID, b.buildWorkerPodSpec(tr, clusterIP)); err != nil {
			return nil, err
		}
	}

	return tr, nil
}

func (b *K8sBackend) execWSURL(podName string, command []string) (string, error) {
	u, err := url.Parse(b.cfg.APIServerURL)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	default:
		return "", fmt.Errorf("unsupported API server scheme %q", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + b.nsPath("/pods/"+url.PathEscape(podName)+"/exec")
	q := url.Values{}
	q.Set("container", "worker")
	q.Set("stdin", "false")
	q.Set("stdout", "true")
	q.Set("stderr", "true")
	q.Set("tty", "false")
	for _, arg := range command {
		q.Add("command", arg)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func appendCappedStream(dst *bytes.Buffer, r io.Reader, maxBytes int, truncated *bool) error {
	rem := int64(maxBytes - dst.Len())
	if rem > 0 {
		n, err := io.CopyN(dst, r, rem)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n == rem {
			var probe [1]byte
			if pn, _ := r.Read(probe[:]); pn > 0 {
				*truncated = true
				_, _ = io.Copy(io.Discard, r)
			}
		}
		return nil
	}
	var probe [1]byte
	if pn, _ := r.Read(probe[:]); pn > 0 {
		*truncated = true
		_, _ = io.Copy(io.Discard, r)
	}
	return nil
}

func parseK8sExecStatus(raw []byte) (int, error) {
	var st struct {
		Status  string `json:"status"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
		Details struct {
			Causes []struct {
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"causes"`
		} `json:"details"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return 0, fmt.Errorf("invalid k8s exec status payload: %w", err)
	}
	if st.Status == "Success" {
		return 0, nil
	}
	for _, c := range st.Details.Causes {
		if c.Reason == "ExitCode" {
			code, err := strconv.Atoi(strings.TrimSpace(c.Message))
			if err != nil {
				return 0, fmt.Errorf("invalid ExitCode %q: %w", c.Message, err)
			}
			return code, nil
		}
	}
	if st.Reason == "NonZeroExitCode" {
		if m := exitCodeMsgRE.FindStringSubmatch(st.Message); len(m) == 2 {
			if code, err := strconv.Atoi(m[1]); err == nil {
				return code, nil
			}
		}
		return 1, nil
	}
	return 0, fmt.Errorf("k8s exec failed (%s): %s", st.Reason, st.Message)
}

func (b *K8sBackend) wsExec(ctx context.Context, podName string, command []string) (stdout, stderr string, exitCode int, truncated bool, err error) {
	wsURL, err := b.execWSURL(podName, command)
	if err != nil {
		return "", "", 0, false, err
	}
	tok, err := b.bearerToken()
	if err != nil {
		return "", "", 0, false, fmt.Errorf("%w: %v", ErrDockerUnavailable, err)
	}
	hdr := http.Header{}
	if tok != "" {
		hdr.Set("Authorization", "Bearer "+tok)
	}
	dialer := websocket.Dialer{
		Proxy:            nil,
		TLSClientConfig:  b.tlsConfig,
		HandshakeTimeout: 15 * time.Second,
		Subprotocols:     []string{"v5.channel.k8s.io", "v4.channel.k8s.io"},
	}
	conn, resp, err := dialer.DialContext(ctx, wsURL, hdr)
	if err != nil {
		if resp != nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound {
				return "", "", 0, false, fmt.Errorf("%w: worker pod %s not found", ErrNotFound, podName)
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			return "", "", 0, false, fmt.Errorf("k8s exec dial HTTP %d: %s: %w", resp.StatusCode, strings.TrimSpace(string(raw)), err)
		}
		return "", "", 0, false, fmt.Errorf("%w: k8s exec dial: %v", ErrDockerUnavailable, err)
	}
	defer conn.Close()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	var outBuf, errBuf bytes.Buffer
	var gotStatus bool
	var statusErr error

	for {
		msgType, r, rerr := conn.NextReader()
		if rerr != nil {
			if websocket.IsCloseError(rerr, websocket.CloseNormalClosure, websocket.CloseGoingAway) || errors.Is(rerr, io.EOF) {
				break
			}
			if gotStatus && strings.Contains(rerr.Error(), "unexpected EOF") {
				break
			}
			return outBuf.String(), errBuf.String(), 0, truncated, rerr
		}
		if msgType != websocket.BinaryMessage {
			_, _ = io.Copy(io.Discard, r)
			continue
		}
		var ch [1]byte
		if _, cerr := io.ReadFull(r, ch[:]); cerr != nil {
			if errors.Is(cerr, io.EOF) {
				continue
			}
			return outBuf.String(), errBuf.String(), 0, truncated, cerr
		}
		switch ch[0] {
		case 1:
			if err := appendCappedStream(&outBuf, r, MaxOutputBytes, &truncated); err != nil {
				return outBuf.String(), errBuf.String(), 0, truncated, err
			}
		case 2:
			if err := appendCappedStream(&errBuf, r, MaxOutputBytes, &truncated); err != nil {
				return outBuf.String(), errBuf.String(), 0, truncated, err
			}
		case 3:
			rawStatus, _ := io.ReadAll(io.LimitReader(r, 64*1024))
			if len(rawStatus) > 0 {
				exitCode, statusErr = parseK8sExecStatus(rawStatus)
				gotStatus = true
			}
		default:
			_, _ = io.Copy(io.Discard, r)
		}
	}

	if statusErr != nil {
		return outBuf.String(), errBuf.String(), 0, truncated, statusErr
	}
	if !gotStatus {
		return outBuf.String(), errBuf.String(), 0, truncated, errors.New("k8s exec stream closed without exit status frame")
	}
	return outBuf.String(), errBuf.String(), exitCode, truncated, nil
}

func (b *K8sBackend) removeExecWorker(ctx context.Context, tr *k8sTaskResources) error {
	tr.cleanupMu.Lock()
	defer tr.cleanupMu.Unlock()
	cctx, cancel := cleanupContext(ctx)
	defer cancel()
	if err := b.deletePodAndWait(cctx, tr.workerPod); err != nil {
		return fmt.Errorf("exec cleanup for task %s: %w", tr.taskID, err)
	}
	return nil
}

// Exec runs req.Argv inside the task's worker Pod via artex-exec-wrap over Kubernetes pods/exec WebSocket.
func (b *K8sBackend) Exec(ctx context.Context, taskID string, req ExecRequest) (ExecResponse, error) {
	start := time.Now()
	tr, err := b.ensureTask(ctx, taskID, req.ScopeDomains, req.ScopeCIDRs)
	if err != nil {
		return ExecResponse{}, err
	}

	wrapped := make([]string, 0, len(req.Argv)+6+2*len(req.Env))
	wrapped = append(wrapped, "/usr/local/bin/artex-exec-wrap")
	if req.Workdir != "" {
		wrapped = append(wrapped, "--workdir", req.Workdir)
	}
	if len(req.Env) > 0 {
		keys := make([]string, 0, len(req.Env))
		for k := range req.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			wrapped = append(wrapped, "--env", k+"="+req.Env[k])
		}
	}
	wrapped = append(wrapped, strconv.Itoa(req.TimeoutMS), "--")
	wrapped = append(wrapped, req.Argv...)

	execCtx, cancel := context.WithTimeout(ctx, time.Duration(req.TimeoutMS)*time.Millisecond+12*time.Second)
	defer cancel()

	execStart := time.Now()
	stdout, stderr, exitCode, truncated, execErr := b.wsExec(execCtx, tr.workerPod, wrapped)
	if err := errors.Join(execErr, execCtx.Err()); err != nil {
		return ExecResponse{}, errors.Join(err, b.removeExecWorker(ctx, tr))
	}

	timedOut := exitCode == 124 && time.Since(execStart) >= time.Duration(req.TimeoutMS)*time.Millisecond
	if timedOut || ctx.Err() != nil {
		if err := b.removeExecWorker(ctx, tr); err != nil {
			return ExecResponse{}, err
		}
	}
	return ExecResponse{
		ExitCode:   exitCode,
		Stdout:     stdout,
		Stderr:     stderr,
		Truncated:  truncated,
		TimedOut:   timedOut,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

// Kill terminates all uid-10001 processes inside the worker Pod via /proc scan,
// falling back to force-deleting the worker Pod while preserving /workspace and egress resources.
func (b *K8sBackend) Kill(ctx context.Context, taskID string) error {
	b.mu.Lock()
	tr := b.tasks[taskID]
	b.mu.Unlock()
	if tr == nil {
		return fmt.Errorf("%w: task %s", ErrNotFound, taskID)
	}

	tr.cleanupMu.Lock()
	defer tr.cleanupMu.Unlock()

	kctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, _, code, _, err := b.wsExec(kctx, tr.workerPod, []string{
		"/usr/local/bin/artex-exec-wrap", "--kill-uid", strconv.Itoa(WorkerUID),
	})
	if err == nil && code == 0 {
		return nil
	}
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	log.Printf("[runner/k8s] /proc uid kill for task %s failed (code=%d err=%v); force-deleting worker pod", taskID, code, err)
	cctx, ccancel := cleanupContext(ctx)
	defer ccancel()
	if derr := b.deletePodAndWait(cctx, tr.workerPod); derr != nil {
		return fmt.Errorf("kill task %s: proc scan (code=%d err=%v); %w", taskID, code, err, derr)
	}
	return nil
}

// Delete removes the task's worker Pod, egress-proxy Pod, Service, and NetworkPolicy,
// while preserving /app/data/tasks/<id> on the persistent volume.
func (b *K8sBackend) Delete(ctx context.Context, taskID string) error {
	b.mu.Lock()
	tr := b.tasks[taskID]
	b.mu.Unlock()
	if tr == nil {
		return fmt.Errorf("%w: task %s", ErrNotFound, taskID)
	}

	tr.cleanupMu.Lock()
	defer tr.cleanupMu.Unlock()

	cctx, cancel := cleanupContext(ctx)
	defer cancel()

	if err := b.deletePodAndWait(cctx, tr.workerPod); err != nil {
		return fmt.Errorf("delete task %s worker pod: %w", taskID, err)
	}
	var errs []error
	if err := b.deletePodAndWait(cctx, tr.proxyPod); err != nil {
		errs = append(errs, err)
	}
	if err := b.deleteResourceIgnore404(cctx, b.nsPath("/services/"+url.PathEscape(tr.proxySvc))); err != nil {
		errs = append(errs, err)
	}
	if err := b.deleteResourceIgnore404(cctx, b.netPolPath("/networkpolicies/"+url.PathEscape(tr.netPolName))); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("delete task %s: %w", taskID, errors.Join(errs...))
	}

	b.mu.Lock()
	if b.tasks[taskID] == tr {
		delete(b.tasks, taskID)
	}
	b.mu.Unlock()
	return nil
}
