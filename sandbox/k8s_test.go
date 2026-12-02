package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type fakeK8sAPIServer struct {
	mu       sync.Mutex
	token    string
	pods     map[string]map[string]any
	services map[string]map[string]any
	netpols  map[string]map[string]any

	execCalls [][]string
	execFn    func(pod string, cmd []string) (stdout, stderr string, exitCode int)
}

func newFakeK8sAPIServer(token string) *fakeK8sAPIServer {
	return &fakeK8sAPIServer{
		token:    token,
		pods:     make(map[string]map[string]any),
		services: make(map[string]map[string]any),
		netpols:  make(map[string]map[string]any),
		execFn: func(_ string, cmd []string) (string, string, int) {
			return "ok:" + strings.Join(cmd, " "), "", 0
		},
	}
}

func (f *fakeK8sAPIServer) handler() http.Handler {
	upgrader := websocket.Upgrader{
		Subprotocols: []string{"v5.channel.k8s.io", "v4.channel.k8s.io"},
		CheckOrigin:  func(*http.Request) bool { return true },
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			http.Error(w, `{"message":"unauthorized"}`, http.StatusUnauthorized)
			return
		}

		p := r.URL.Path
		switch {
		case p == "/api/v1/namespaces/artex/pods" && r.Method == http.MethodGet:
			f.mu.Lock()
			items := make([]any, 0, len(f.pods))
			for _, pod := range f.pods {
				items = append(items, pod)
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})

		case p == "/api/v1/namespaces/artex/pods" && r.Method == http.MethodPost:
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			meta, _ := obj["metadata"].(map[string]any)
			name, _ := meta["name"].(string)
			f.mu.Lock()
			if _, exists := f.pods[name]; exists {
				f.mu.Unlock()
				http.Error(w, `{"reason":"AlreadyExists"}`, http.StatusConflict)
				return
			}
			obj["status"] = map[string]any{
				"phase": "Running",
				"conditions": []any{
					map[string]any{"type": "Ready", "status": "True"},
				},
			}
			f.pods[name] = obj
			f.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)

		case strings.HasPrefix(p, "/api/v1/namespaces/artex/pods/") && strings.HasSuffix(p, "/exec"):
			name := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v1/namespaces/artex/pods/"), "/exec")
			f.mu.Lock()
			_, exists := f.pods[name]
			execFn := f.execFn
			cmd := r.URL.Query()["command"]
			if exists {
				f.execCalls = append(f.execCalls, cmd)
			}
			f.mu.Unlock()
			if !exists {
				http.Error(w, `{"reason":"NotFound"}`, http.StatusNotFound)
				return
			}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			outStr, errStr, code := execFn(name, cmd)
			if outStr != "" {
				_ = conn.WriteMessage(websocket.BinaryMessage, append([]byte{1}, []byte(outStr)...))
			}
			if errStr != "" {
				_ = conn.WriteMessage(websocket.BinaryMessage, append([]byte{2}, []byte(errStr)...))
			}
			var statusPayload map[string]any
			if code == 0 {
				statusPayload = map[string]any{"status": "Success"}
			} else {
				statusPayload = map[string]any{
					"status":  "Failure",
					"reason":  "NonZeroExitCode",
					"message": "command terminated with non-zero exit code",
					"details": map[string]any{
						"causes": []any{
							map[string]any{"reason": "ExitCode", "message": jsonNumberString(code)},
						},
					},
				}
			}
			rawSt, _ := json.Marshal(statusPayload)
			_ = conn.WriteMessage(websocket.BinaryMessage, append([]byte{3}, rawSt...))
			_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))

		case strings.HasPrefix(p, "/api/v1/namespaces/artex/pods/"):
			name := strings.TrimPrefix(p, "/api/v1/namespaces/artex/pods/")
			f.mu.Lock()
			pod, exists := f.pods[name]
			if r.Method == http.MethodDelete {
				delete(f.pods, name)
			}
			f.mu.Unlock()
			if !exists {
				http.Error(w, `{"reason":"NotFound"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(pod)

		case p == "/api/v1/namespaces/artex/services" && r.Method == http.MethodPost:
			var obj map[string]any
			_ = json.NewDecoder(r.Body).Decode(&obj)
			meta, _ := obj["metadata"].(map[string]any)
			name, _ := meta["name"].(string)
			spec, _ := obj["spec"].(map[string]any)
			if spec == nil {
				spec = map[string]any{}
			}
			spec["clusterIP"] = "10.43.100.55"
			obj["spec"] = spec
			f.mu.Lock()
			f.services[name] = obj
			f.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)

		case strings.HasPrefix(p, "/api/v1/namespaces/artex/services/"):
			name := strings.TrimPrefix(p, "/api/v1/namespaces/artex/services/")
			f.mu.Lock()
			svc, exists := f.services[name]
			if r.Method == http.MethodDelete {
				delete(f.services, name)
			}
			f.mu.Unlock()
			if !exists {
				http.Error(w, `{"reason":"NotFound"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(svc)

		case p == "/apis/networking.k8s.io/v1/namespaces/artex/networkpolicies" && r.Method == http.MethodPost:
			var obj map[string]any
			_ = json.NewDecoder(r.Body).Decode(&obj)
			meta, _ := obj["metadata"].(map[string]any)
			name, _ := meta["name"].(string)
			f.mu.Lock()
			f.netpols[name] = obj
			f.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)

		case strings.HasPrefix(p, "/apis/networking.k8s.io/v1/namespaces/artex/networkpolicies/"):
			name := strings.TrimPrefix(p, "/apis/networking.k8s.io/v1/namespaces/artex/networkpolicies/")
			f.mu.Lock()
			np, exists := f.netpols[name]
			if r.Method == http.MethodDelete {
				delete(f.netpols, name)
			}
			f.mu.Unlock()
			if !exists {
				http.Error(w, `{"reason":"NotFound"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(np)

		default:
			_, _ = io.Copy(io.Discard, r.Body)
			http.NotFound(w, r)
		}
	})
}

func jsonNumberString(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestK8sBackendLifecycleNodeSelectorExecAndCleanup(t *testing.T) {
	api := newFakeK8sAPIServer("sa-secret-token")
	srv := httptest.NewServer(api.handler())
	defer srv.Close()

	nodeSel, err := ParseNodeSelector("kubernetes.io/arch=amd64,kubernetes.io/hostname=z640")
	if err != nil {
		t.Fatal(err)
	}

	wsDir := t.TempDir()
	auditDir := t.TempDir()
	b, err := NewK8sBackend(K8sConfig{
		APIServerURL:  srv.URL,
		BearerToken:   "sa-secret-token",
		Namespace:     "artex",
		WorkerImage:   "ghcr.io/cyrillemortier/artex-worker:latest",
		ProxyImage:    "ghcr.io/cyrillemortier/artex-egress-proxy:latest",
		DataPVC:       "artex-data",
		WorkspaceRoot: wsDir,
		AuditRoot:     auditDir,
		NodeSelector:  nodeSel,
		PollInterval:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := b.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	// Execute a command on task "42" -> spawns NetworkPolicy, Service, Egress Pod, Worker Pod on Z640.
	res, err := b.Exec(ctx, "42", ExecRequest{
		Argv:         []string{"bash", "-c", "id"},
		Workdir:      "/workspace/main",
		TimeoutMS:    30000,
		Env:          map[string]string{"TARGET_HOST": "192.168.1.50"},
		ScopeDomains: []string{"lab.local"},
		ScopeCIDRs:   []string{"192.168.1.0/24"},
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if res.ExitCode != 0 || !strings.Contains(res.Stdout, "--workdir /workspace/main --env TARGET_HOST=192.168.1.50 30000 -- bash -c id") {
		t.Fatalf("unexpected Exec result: %+v", res)
	}

	api.mu.Lock()
	workerPod := api.pods["artex-worker-42"]
	proxyPod := api.pods["artex-egress-42"]
	_, hasSvc := api.services["artex-egress-42"]
	_, hasNP := api.netpols["artex-netpol-42"]
	api.mu.Unlock()

	if workerPod == nil || proxyPod == nil || !hasSvc || !hasNP {
		t.Fatalf("missing k8s resources: worker=%v proxy=%v svc=%v netpol=%v", workerPod != nil, proxyPod != nil, hasSvc, hasNP)
	}

	// Verify nodeSelector pins both Pods onto Z640 (amd64) and disables SA token automount.
	wSpec := workerPod["spec"].(map[string]any)
	if wSpec["automountServiceAccountToken"] != false {
		t.Fatalf("worker automountServiceAccountToken = %v, want false", wSpec["automountServiceAccountToken"])
	}
	gotSel, _ := wSpec["nodeSelector"].(map[string]any)
	if gotSel["kubernetes.io/arch"] != "amd64" || gotSel["kubernetes.io/hostname"] != "z640" {
		t.Fatalf("worker nodeSelector = %v, want amd64 + z640", gotSel)
	}

	// Test Recover from a fresh K8sBackend instance against the same cluster state.
	b2, err := NewK8sBackend(K8sConfig{
		APIServerURL: srv.URL,
		BearerToken:  "sa-secret-token",
		Namespace:    "artex",
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := b2.Recover(ctx)
	if err != nil || n != 1 || b2.WorkerCount() != 1 {
		t.Fatalf("Recover = (%d, %v), count=%d", n, err, b2.WorkerCount())
	}

	// Non-zero exit code + truncation check (> 1 MiB output).
	api.mu.Lock()
	api.execFn = func(_ string, _ []string) (string, string, int) {
		return strings.Repeat("x", MaxOutputBytes+512), "warn-line", 7
	}
	api.mu.Unlock()

	res2, err := b.Exec(ctx, "42", ExecRequest{
		Argv:      []string{"scan"},
		Workdir:   "/workspace",
		TimeoutMS: 30000,
	})
	if err != nil {
		t.Fatalf("Exec non-zero: %v", err)
	}
	if res2.ExitCode != 7 || !res2.Truncated || len(res2.Stdout) != MaxOutputBytes || res2.Stderr != "warn-line" {
		t.Fatalf("unexpected non-zero/truncated result: code=%d trunc=%v len=%d stderr=%q", res2.ExitCode, res2.Truncated, len(res2.Stdout), res2.Stderr)
	}

	// Kill when --kill-uid fails falls back to force-deleting worker Pod while keeping proxy + svc + netpol.
	api.mu.Lock()
	api.execFn = func(_ string, _ []string) (string, string, int) {
		return "", "surviving pid", 1
	}
	api.mu.Unlock()

	if err := b.Kill(ctx, "42"); err != nil {
		t.Fatalf("Kill fallback: %v", err)
	}
	api.mu.Lock()
	_, workerStillThere := api.pods["artex-worker-42"]
	_, proxyStillThere := api.pods["artex-egress-42"]
	api.mu.Unlock()
	if workerStillThere || !proxyStillThere {
		t.Fatalf("after Kill fallback: worker=%v (want false), proxy=%v (want true)", workerStillThere, proxyStillThere)
	}

	// Delete removes all remaining resources (proxy Pod, Service, NetworkPolicy).
	if err := b.Delete(ctx, "42"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	api.mu.Lock()
	remPods, remSvcs, remNPs := len(api.pods), len(api.services), len(api.netpols)
	api.mu.Unlock()
	if remPods != 0 || remSvcs != 0 || remNPs != 0 {
		t.Fatalf("leaked k8s resources after Delete: pods=%d svcs=%d netpols=%d", remPods, remSvcs, remNPs)
	}
	if err := b.Delete(ctx, "42"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Delete = %v, want ErrNotFound", err)
	}
}

func TestK8sTaskKeyCollisionFreeAndRFC1123(t *testing.T) {
	if got := k8sTaskKey("42"); got != "42" {
		t.Fatalf("k8sTaskKey(42) = %q, want 42", got)
	}
	a := k8sTaskKey("Task_Foo.1")
	b := k8sTaskKey("task-foo-1")
	if a == b {
		t.Fatalf("collision between Task_Foo.1 and task-foo-1: %q", a)
	}
	if strings.ToLower(a) != a || strings.ContainsAny(a, "_.") {
		t.Fatalf("non-RFC1123 key: %q", a)
	}
}
