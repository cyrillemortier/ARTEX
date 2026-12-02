# Déploiement ARTEX natif sur k3s (épinglé sur HP Z640 — Debian 13)

Ce dossier déploie ARTEX nativement sur **k3s** grâce au nouveau backend Kubernetes (`ARTEX_RUNNER_BACKEND=k8s` dans `sandbox/k8s.go`) :

- **Zéro `dockerd` ni conteneur `privileged` (`dind`)** : votre réseau Flannel / `iptables` entre la Debian 13 du Z640 et vos téléphones reste intact.
- **Instanciation automatique de Pods** : dès qu'une tâche démarre dans l'interface web, `artex-runner` crée automatiquement dans le namespace `artex` :
  - `NetworkPolicy` `artex-netpol-<id>` (bloque tout trafic entrant et oblige le Pod worker à sortir uniquement par son proxy de tâche sur `:3128` / `:1080`)
  - `Service` + `Pod` `artex-egress-<id>` (filtre le scope IP/domaine autorisé)
  - `Pod` `artex-worker-<id>` (`uid 10001`, `readOnlyRootFilesystem`, `capDrop: ALL`, `automountServiceAccountToken: false`)
- **Épinglé uniquement sur le Z640** : `nodeSelector` (`kubernetes.io/arch: amd64` + nom d'hôte du Z640) sur tous les Pods de contrôle **et** sur tous les Pods `worker`/`egress` créés dynamiquement (`ARTEX_K8S_NODE_SELECTOR`). Rien ne part sur vos téléphones `arm64`.

---

## Option A — Déployer en 1 commande via Podman local + import `k3s ctr` (100 % autonome sur le Z640)

Sur la Debian 13 du Z640, Podman fonctionne **sans démon** (`daemonless`), donc il ne modifie jamais les règles `iptables` de k3s :

```bash
sudo apt-get update && sudo apt-get install -y podman git curl
git clone -b feat/k8s-backend https://github.com/cyrillemortier/ARTEX.git
cd ARTEX
./k8s/deploy-z640.sh --build-local
```

Ce script compile les 4 images, les importe directement dans le `containerd` interne de k3s (`sudo k3s ctr -n k8s.io images import -`), génère les secrets aléatoires (`POSTGRES_PASSWORD`, `ARTEX_RUNNER_TOKEN`), applique `k8s/artex-z640.yaml` et attend que les Pods soient `Ready`.

---

## Option B — Déployer depuis GitHub Container Registry (sans compiler sur le Z640)

Le workflow `.github/workflows/k3s-images.yml` publie automatiquement les 4 images sur `ghcr.io/cyrillemortier/artex*` :

1. Dans vos packages GitHub (`https://github.com/users/cyrillemortier/packages`), passez la visibilité des 4 packages (`artex`, `artex-runner`, `artex-worker`, `artex-egress-proxy`) en **Public** *(ou créez un `imagePullSecret` dans le namespace `artex`)*.
2. Sur le Z640 :
   ```bash
   ./k8s/deploy-z640.sh
   ```

---

## Accéder à l'interface Web et vérifier l'instanciation automatique des Pods

1. **Ouvrir l'UI en local** (depuis le Z640, ou depuis votre PC si `kubectl` pointe sur k3s) :
   ```bash
   kubectl -n artex port-forward svc/artex 8787:8787
   ```
   *(Ou via tunnel SSH depuis un autre poste : `ssh -L 8787:127.0.0.1:8787 <user>@<ip-z640>` pendant que le `port-forward` tourne sur le Z640).*
   Rendez-vous ensuite sur `http://localhost:8787`.

2. **Observer la création automatique des Pods lors d'un scan** :
   ```bash
   kubectl -n artex get pods -o wide -w
   ```
   Vous verrez `artex-egress-<id>` et `artex-worker-<id>` apparaître automatiquement sur le nœud Z640 au lancement d'une tâche, puis disparaître à la suppression de la tâche.

3. **Brancher un Ollama local tournant sur le Z640** *(optionnel)* :
   Si Ollama écoute sur le Z640 (ex. `192.168.x.y:11434`), autorisez son endpoint privé :
   ```bash
   kubectl -n artex patch secret artex-secrets -p '{"stringData":{"ARTEX_LLM_PRIVATE_ENDPOINTS":"192.168.x.y:11434"}}'
   kubectl -n artex rollout restart deployment/artex
   ```
