#!/usr/bin/env bash
# Deploy ARTEX onto a k3s cluster with all Pods (control plane + auto-spawned
# per-task worker & egress-proxy Pods) pinned onto the Debian 13 HP Z640 node.
#
# Safe for k3s: NEVER installs or starts dockerd, so Flannel / iptables FORWARD
# rules on Debian 13 are never disturbed.
#
# Usage:
#   ./k8s/deploy-z640.sh                                    # Deploy from ghcr.io/cyrillemortier/*
#   ./k8s/deploy-z640.sh --registry gitea.monlab.lan/user   # Deploy from your Gitea Container Registry
#   ./k8s/deploy-z640.sh --build-local                      # Build locally with Podman & import into k3s
#   ./k8s/deploy-z640.sh --node <hostname>                  # Pin explicitly to a specific node hostname
set -euo pipefail

cd "$(cd "$(dirname "$0")/.." && pwd)"

info() { printf '\033[36m[*]\033[0m %s\n' "$*"; }
ok()   { printf '\033[32m[+]\033[0m %s\n' "$*"; }
warn() { printf '\033[33m[!]\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[31m[x]\033[0m %s\n' "$*" >&2; exit 1; }
rand() { head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 28; }

BUILD_LOCAL=0
TARGET_NODE=""
IMAGE_PREFIX="${ARTEX_IMAGE_PREFIX:-ghcr.io/cyrillemortier}"
IMAGE_TAG="${ARTEX_IMAGE_TAG:-latest}"

while [ $# -gt 0 ]; do
  case "$1" in
    --build-local)
      BUILD_LOCAL=1
      IMAGE_PREFIX="artex-local"
      IMAGE_TAG="z640"
      shift
      ;;
    --registry)
      IMAGE_PREFIX="${2:?--registry requires <gitea-host>/<owner>}"
      IMAGE_PREFIX="${IMAGE_PREFIX%/}"
      shift 2
      ;;
    --node)
      TARGET_NODE="${2:?--node requires a node name}"
      shift 2
      ;;
    --tag)
      IMAGE_TAG="${2:?--tag requires an image tag}"
      shift 2
      ;;
    -h|--help)
      sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      die "unknown option: $1 (use --help)"
      ;;
  esac
done

# Detect a working kubectl command (on k3s, /usr/local/bin/kubectl exists for all
# users, but /etc/rancher/k3s/k3s.yaml is mode 0600 root-only by default, causing
# unprivileged `kubectl` to fall back to localhost:8080).
KUBECTL=()
if command -v kubectl >/dev/null 2>&1 && kubectl get --raw=/readyz >/dev/null 2>&1; then
  KUBECTL=(kubectl)
elif command -v k3s >/dev/null 2>&1 && sudo test -f /etc/rancher/k3s/k3s.yaml && sudo k3s kubectl get --raw=/readyz >/dev/null 2>&1; then
  KUBECTL=(sudo k3s kubectl)
elif command -v kubectl >/dev/null 2>&1 && sudo test -f /etc/rancher/k3s/k3s.yaml && sudo KUBECONFIG=/etc/rancher/k3s/k3s.yaml kubectl get --raw=/readyz >/dev/null 2>&1; then
  KUBECTL=(sudo KUBECONFIG=/etc/rancher/k3s/k3s.yaml kubectl)
else
  if systemctl is-active --quiet k3s-agent 2>/dev/null && ! sudo test -f /etc/rancher/k3s/k3s.yaml; then
    die "Z640 is running 'k3s-agent' (worker node), so /etc/rancher/k3s/k3s.yaml lives on your k3s server (master) node. Copy k3s.yaml to ~/.kube/config (replacing 127.0.0.1 with the master IP), or run deploy-z640.sh from the k3s master node."
  fi
  die "cannot reach k3s API server (checked kubectl and sudo k3s kubectl). Is k3s running ('sudo systemctl status k3s') or is KUBECONFIG needed?"
fi

# Verify cluster access & auto-detect amd64 Z640 node
info "Checking k3s nodes..."
"${KUBECTL[@]}" get nodes -o wide

if [ -z "$TARGET_NODE" ]; then
  AMD64_COUNT="$("${KUBECTL[@]}" get nodes -l kubernetes.io/arch=amd64 -o name | wc -l | tr -d ' ')"
  if [ "$AMD64_COUNT" = "0" ]; then
    die "no kubernetes.io/arch=amd64 node found in this k3s cluster"
  elif [ "$AMD64_COUNT" = "1" ]; then
    TARGET_NODE="$("${KUBECTL[@]}" get nodes -l kubernetes.io/arch=amd64 -o jsonpath='{.items[0].metadata.name}')"
    ok "Detected single amd64 node (Z640): ${TARGET_NODE}"
  else
    warn "Multiple amd64 nodes detected; pinning to kubernetes.io/arch=amd64 (pass --node <z640-name> to lock to one host)"
  fi
fi

# Optional daemonless local build + import into k3s containerd (no dockerd needed!)
if [ "$BUILD_LOCAL" -eq 1 ]; then
  command -v podman >/dev/null 2>&1 || die "--build-local requires podman ('sudo apt-get install -y podman' — daemonless, safe alongside k3s)"
  command -v k3s >/dev/null 2>&1 || die "--build-local must be run directly on the k3s Z640 host so 'k3s ctr images import' is available"

  BUILD_REV="$(git rev-parse HEAD 2>/dev/null || echo local)"
  BUILD_VER="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"

  build_and_import() {
    local img="$1" df="$2"
    shift 2
    info "Building ${img} with podman (${df})..."
    podman build --format docker -f "$df" "$@" -t "$img" .
    info "Importing ${img} into k3s containerd..."
    podman save --format docker-archive "$img" | sudo k3s ctr -n k8s.io images import -
    ok "Imported ${img}"
  }

  build_and_import "${IMAGE_PREFIX}/artex-runner:${IMAGE_TAG}" Dockerfile.runner \
    --build-arg "ARTEX_VERSION=${BUILD_VER}"
  build_and_import "${IMAGE_PREFIX}/artex-worker:${IMAGE_TAG}" Dockerfile.worker
  build_and_import "${IMAGE_PREFIX}/artex-egress-proxy:${IMAGE_TAG}" Dockerfile.egress-proxy
  build_and_import "${IMAGE_PREFIX}/artex:${IMAGE_TAG}" Dockerfile \
    --build-arg "ARTEX_VERSION=${BUILD_VER}" \
    --build-arg "ARTEX_REVISION=${BUILD_REV}"
fi

# Ensure namespace exists
"${KUBECTL[@]}" create namespace artex --dry-run=client -o yaml | "${KUBECTL[@]}" apply -f -

# Create artex-secrets once (idempotent: preserves existing DB password & runner token across upgrades)
if ! "${KUBECTL[@]}" -n artex get secret artex-secrets >/dev/null 2>&1; then
  info "Generating random POSTGRES_PASSWORD and ARTEX_RUNNER_TOKEN in secret/artex-secrets..."
  "${KUBECTL[@]}" -n artex create secret generic artex-secrets \
    --from-literal="POSTGRES_PASSWORD=$(rand)" \
    --from-literal="ARTEX_RUNNER_TOKEN=$(rand)" \
    --from-literal="ANTHROPIC_API_KEY=${ANTHROPIC_API_KEY:-}" \
    --from-literal="OPENAI_API_KEY=${OPENAI_API_KEY:-}" \
    --from-literal="ARTEX_LLM_PRIVATE_ENDPOINTS=${ARTEX_LLM_PRIVATE_ENDPOINTS:-}"
  ok "Secret artex/artex-secrets created"
else
  info "Reusing existing secret artex/artex-secrets"
fi

# Render manifest with selected image prefix/tag and optional Z640 hostname pin
TMP_MANIFEST="$(mktemp)"
trap 'rm -f "$TMP_MANIFEST"' EXIT

RUNNER_NODE_SEL="kubernetes.io/arch=amd64"
if [ -n "$TARGET_NODE" ]; then
  RUNNER_NODE_SEL="kubernetes.io/arch=amd64,kubernetes.io/hostname=${TARGET_NODE}"
fi

sed \
  -e "s|ghcr.io/cyrillemortier/artex-runner:latest|${IMAGE_PREFIX}/artex-runner:${IMAGE_TAG}|g" \
  -e "s|ghcr.io/cyrillemortier/artex-worker:latest|${IMAGE_PREFIX}/artex-worker:${IMAGE_TAG}|g" \
  -e "s|ghcr.io/cyrillemortier/artex-egress-proxy:latest|${IMAGE_PREFIX}/artex-egress-proxy:${IMAGE_TAG}|g" \
  -e "s|ghcr.io/cyrillemortier/artex:latest|${IMAGE_PREFIX}/artex:${IMAGE_TAG}|g" \
  -e "s|value: \"kubernetes.io/arch=amd64\"|value: \"${RUNNER_NODE_SEL}\"|g" \
  k8s/artex-z640.yaml > "$TMP_MANIFEST"

if [ -n "$TARGET_NODE" ]; then
  # Also pin control-plane Pods explicitly to TARGET_NODE
  sed -i "s|kubernetes.io/arch: amd64|kubernetes.io/arch: amd64\n        kubernetes.io/hostname: ${TARGET_NODE}|g" "$TMP_MANIFEST"
fi

info "Applying k8s/artex-z640.yaml..."
"${KUBECTL[@]}" apply -f "$TMP_MANIFEST"

info "Waiting for postgres, artex-runner, and artex Pods on ${TARGET_NODE:-amd64}..."
"${KUBECTL[@]}" -n artex rollout status statefulset/postgres --timeout=180s
"${KUBECTL[@]}" -n artex rollout status deployment/artex-runner --timeout=180s
"${KUBECTL[@]}" -n artex rollout status deployment/artex --timeout=300s

echo ""
ok "ARTEX is running on k3s (pinned to ${TARGET_NODE:-amd64})!"
"${KUBECTL[@]}" -n artex get pods -o wide
echo ""
info "Open the Web UI locally (without exposing it to the LAN):"
echo "  ${KUBECTL[*]} -n artex port-forward svc/artex 8787:8787"
echo "  Then visit: http://localhost:8787"
echo ""
info "Watch dynamic task Pods spawn automatically when you start a scan:"
echo "  ${KUBECTL[*]} -n artex get pods -w"
