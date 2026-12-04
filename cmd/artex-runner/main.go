package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Autumn-27/artex/sandbox"
)

var version = "dev"

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func main() {
	token := strings.TrimSpace(os.Getenv(sandbox.EnvRunnerToken))
	if token == "" {
		log.Fatalf("[runner] %s is required (refusing to start unauthenticated)", sandbox.EnvRunnerToken)
	}
	addr := envOr("ARTEX_RUNNER_ADDR", sandbox.DefaultRunnerAddr)
	sock := envOr("DOCKER_SOCK", "/var/run/docker.sock")
	if dh := strings.TrimSpace(os.Getenv("DOCKER_HOST")); strings.HasPrefix(dh, "unix://") {
		sock = strings.TrimPrefix(dh, "unix://")
	}

	wsRoot := envOr(sandbox.EnvWorkspaceRoot, sandbox.DefaultWorkspaceRoot)
	auditRoot := envOr(sandbox.EnvAuditRoot, sandbox.DefaultAuditRoot)
	workerImg := envOr(sandbox.EnvWorkerImage, sandbox.DefaultWorkerImage)
	proxyImg := envOr(sandbox.EnvProxyImage, sandbox.DefaultProxyImage)

	backendKind := strings.ToLower(envOr(sandbox.EnvRunnerBackend, sandbox.BackendDocker))
	var backend sandbox.Backend
	switch backendKind {
	case sandbox.BackendDocker:
		hostWSRoot := envOr("ARTEX_HOST_WORKSPACE_ROOT", wsRoot)
		hostAuditRoot := envOr("ARTEX_HOST_AUDIT_ROOT", auditRoot)
		backend = sandbox.NewDockerBackend(sandbox.DockerConfig{
			SocketPath:        sock,
			WorkerImage:       workerImg,
			ProxyImage:        proxyImg,
			WorkspaceRoot:     wsRoot,
			HostWorkspaceRoot: hostWSRoot,
			AuditRoot:         auditRoot,
			HostAuditRoot:     hostAuditRoot,
			TaskNetPrefix:     envOr(sandbox.EnvTaskNetPrefix, sandbox.DefaultTaskNetPrefix),
			EgressNet:         envOr(sandbox.EnvEgressNet, sandbox.DefaultEgressNet),
		})
	case sandbox.BackendK8s, "kubernetes", "k3s":
		nodeSel, err := sandbox.ParseNodeSelector(os.Getenv(sandbox.EnvK8sNodeSelector))
		if err != nil {
			log.Fatalf("[runner] invalid %s: %v", sandbox.EnvK8sNodeSelector, err)
		}
		var readyTimeout time.Duration
		if raw := strings.TrimSpace(os.Getenv(sandbox.EnvK8sPodReadyTimeout)); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil {
				log.Fatalf("[runner] invalid %s=%q: %v", sandbox.EnvK8sPodReadyTimeout, raw, err)
			}
			readyTimeout = d
		}
		kb, err := sandbox.NewK8sBackend(sandbox.K8sConfig{
			Namespace:       os.Getenv(sandbox.EnvK8sNamespace),
			WorkerImage:     workerImg,
			ProxyImage:      proxyImg,
			DataPVC:         os.Getenv(sandbox.EnvK8sDataPVC),
			WorkspaceRoot:   wsRoot,
			AuditRoot:       auditRoot,
			NodeSelector:    nodeSel,
			ImagePullPolicy: envOr(sandbox.EnvK8sImagePullPolicy, sandbox.DefaultImagePullPolicy),
			PodReadyTimeout: readyTimeout,
			WorkerCPULimit:  os.Getenv(sandbox.EnvK8sWorkerCPULimit),
			WorkerMemLimit:  os.Getenv(sandbox.EnvK8sWorkerMemLimit),
		})
		if err != nil {
			log.Fatalf("[runner] k8s backend init failed: %v", err)
		}
		backend = kb
		log.Printf("[runner] using kubernetes backend (pvc=%q nodeSelector=%v)", os.Getenv(sandbox.EnvK8sDataPVC), nodeSel)
	default:
		log.Fatalf("[runner] unsupported %s=%q (want %q or %q)", sandbox.EnvRunnerBackend, backendKind, sandbox.BackendDocker, sandbox.BackendK8s)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if n, err := backend.Recover(ctx); err != nil {
		log.Printf("[runner] startup recovery warning: %v", err)
	} else {
		log.Printf("[runner] recovered %d managed task sandbox(es) by label", n)
	}

	rs, err := sandbox.NewRunnerServer(token, version, backend)
	if err != nil {
		log.Fatalf("[runner] init failed: %v", err)
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           rs.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("[runner] listening on %s (version=%s)", addr, version)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[runner] serve failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("[runner] shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
}
