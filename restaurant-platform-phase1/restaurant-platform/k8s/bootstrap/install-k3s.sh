#!/usr/bin/env bash
# Installs the platform on a k3s machine that does not have it yet. To update a cluster that already runs it, use
# k8s/realign/realign-live-cluster.sh instead: this script refuses to touch releases it did not create.
#
#   bash k8s/bootstrap/install-k3s.sh                    # the pipeline, dashboard and narrator
#   bash k8s/bootstrap/install-k3s.sh --with-monitoring  # also Prometheus, Grafana and Alertmanager
#   bash k8s/bootstrap/install-k3s.sh --skip-narrator    # no Ollama needed; findings are stored but not narrated
#   bash k8s/bootstrap/install-k3s.sh --dry-run          # print the steps, change nothing
#
# Safe to re-run after a failure: generated credentials are kept and reused.
# Needs: Linux (WSL2 with systemd is fine), sudo, a working `docker`, curl, openssl, python3. k3s and Helm are installed
# if missing, after asking. The narrator needs Ollama on this machine, listening on the node's address (not only
# 127.0.0.1); that also exposes it to anything else that can reach that address.
#
# Not set up: MinIO and database backups (k8s/harden), dashboard TLS (k8s/web-tls), the game bridge (game/k8s).
set -Eeuo pipefail

NS=kafka
MARKER=restaurant-platform-bootstrap
STRIMZI_CHART=https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.2.0/strimzi-kafka-operator-helm-3-chart-1.2.0.tgz
OLLAMA_MODEL="${OLLAMA_MODEL:-qwen2.5:3b-instruct}"
DRY=0 MONITORING=0 NARRATOR=1

usage() { sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; }
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --with-monitoring) MONITORING=1 ;;
    --skip-narrator) NARRATOR=0 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $arg" >&2; usage >&2; exit 2 ;;
  esac
done

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
SECRETS=k8s/secrets/bootstrap

step() { echo; echo "== $*"; }
die() { echo "error: $*" >&2; exit 1; }
run() { echo "+ $*"; [ "$DRY" = 1 ] || "$@"; }
confirm() {
  local answer
  read -r -p "$1 [y/N] " answer || return 1
  [ "$answer" = y ] || [ "$answer" = Y ]
}
trap 'echo "stopped at line $LINENO. Fix the cause and re-run; see: kubectl get pods -n $NS" >&2' ERR

# name|dockerfile|build context
IMAGES=(
  "mqtt-kafka-bridge|services/mqtt-kafka-bridge/Dockerfile|services"
  "edge-simulator|edge-simulators/Dockerfile|."
  "storage-consumer|storage/consumer/Dockerfile|."
  "ticket-timing-aggregator|services/ticket-timing-aggregator/Dockerfile|services"
  "anomaly-detector|services/anomaly-detector/Dockerfile|services"
  "causal-engine|services/causal-engine/Dockerfile|services"
  "scenario-injection-controller|services/scenario-injection-controller/Dockerfile|services"
  "digital-twin|services/digital-twin/Dockerfile|services"
  "dashboard-api|services/dashboard-api/Dockerfile|services"
  "dashboard-web|services/dashboard-web/Dockerfile|services/dashboard-web"
)
[ "$NARRATOR" = 1 ] && IMAGES+=("finding-narrator|services/finding-narrator/Dockerfile|services")
[ "$MONITORING" = 1 ] && IMAGES+=("alert-relay|services/alert-relay/Dockerfile|services/alert-relay")

# Installed in this order; each release is named after its chart. The simulators come last, so nothing they publish
# goes out before its consumers exist.
APPS=(mqtt-kafka-bridge storage-consumer ticket-timing-aggregator anomaly-detector causal-engine finding-reviewer
  scenario-injection-controller digital-twin dashboard)
[ "$NARRATOR" = 1 ] && APPS+=(llm-narrator)
APPS+=(edge-simulators)

step "0. check this machine"
for tool in docker curl openssl python3 sudo base64; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done
if [ "$DRY" = 0 ]; then
  docker info >/dev/null 2>&1 || die "docker does not work for this user (is it running? are you in the docker group?)"
  free_gb=$(df -BG --output=avail . | tail -1 | tr -dc 0-9)
  [ "$free_gb" -ge 30 ] || echo "warning: ${free_gb} GB free; images are stored by both docker and k3s, so allow about 30 GB"
  mem_gb=$(awk '/MemTotal/ {printf "%d", $2/1048576}' /proc/meminfo)
  [ "$mem_gb" -ge 7 ] || echo "warning: ${mem_gb} GB of memory; the cluster needs about 6 GB free"
fi

step "1. k3s and Helm"
if ! command -v k3s >/dev/null; then
  if [ "$DRY" = 1 ]; then echo "+ curl -sfL https://get.k3s.io | sudo sh -"
  else
    confirm "k3s is not installed. Download its installer from get.k3s.io and run it as root?" || die "k3s is required"
    curl -sfL https://get.k3s.io | sudo sh -
  fi
fi
if ! command -v helm >/dev/null; then
  if [ "$DRY" = 1 ]; then echo "+ install Helm with get-helm-3"
  else
    confirm "Helm is not installed. Download its installer from the Helm repository and run it?" || die "Helm is required"
    curl -sfL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
  fi
fi

# A private copy of k3s's kubeconfig: every command below then talks to this k3s and nothing else, and ~/.kube is untouched.
export KUBECONFIG="$PWD/$SECRETS/kubeconfig"
if [ "$DRY" = 0 ]; then
  command -v kubectl >/dev/null || die "kubectl is not on PATH (k3s normally links it into /usr/local/bin)"
  (umask 077; mkdir -p "$SECRETS"; sudo cat /etc/rancher/k3s/k3s.yaml > "$KUBECONFIG")
  chmod 700 k8s/secrets "$SECRETS"
  for _ in $(seq 60); do grep -q ' Ready' <<<"$(kubectl get nodes 2>/dev/null || true)" && break; sleep 5; done
  kubectl wait --for=condition=Ready node --all --timeout=60s >/dev/null

  if ! kubectl get configmap "$MARKER" -n "$NS" >/dev/null 2>&1; then
    existing=$(helm list -n "$NS" -q 2>/dev/null || true)
    [ -z "$existing" ] || die "namespace $NS already has Helm releases ($(echo $existing)). Use k8s/realign/realign-live-cluster.sh"
  fi
fi

NODE_IP=""
if [ "$NARRATOR" = 1 ]; then
  step "2. Ollama and the model $OLLAMA_MODEL"
  if [ "$DRY" = 1 ]; then echo "+ check Ollama on the node's address and pull $OLLAMA_MODEL"
  else
    NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
    curl -sf --max-time 10 "http://$NODE_IP:11434/api/tags" >/dev/null || die "no Ollama at http://$NODE_IP:11434.
  Install it (https://ollama.com/download), make it listen on that address:
    sudo systemctl edit ollama      # add under [Service]:  Environment=\"OLLAMA_HOST=0.0.0.0\"
    sudo systemctl restart ollama
  then re-run. Or re-run with --skip-narrator."
    # The pull must finish before the narrator starts: a finding that arrives while the model is missing is lost.
    reply=$(curl -sf "http://$NODE_IP:11434/api/pull" -d "{\"model\": \"$OLLAMA_MODEL\", \"stream\": false}" || true)
    grep -q '"success"' <<<"$reply" || die "could not pull $OLLAMA_MODEL"
  fi
fi

step "3. build the images and import them into k3s"
# The localhost/ prefix is what the charts ask for; Docker does not add it by itself.
for entry in "${IMAGES[@]}"; do
  IFS='|' read -r name dockerfile context <<<"$entry"
  image="localhost/local/$name:1.0"
  run docker build --network=host -t "$image" -f "$dockerfile" "$context"
  echo "+ docker save $image | sudo k3s ctr images import -"
  [ "$DRY" = 1 ] || docker save "$image" | sudo k3s ctr images import - >/dev/null
done

step "4. namespace and credentials"
new_password() { openssl rand -hex 16; }
have_secret() { kubectl get secret "$1" -n "$NS" >/dev/null 2>&1; }
if [ "$DRY" = 1 ]; then
  echo "+ create namespace $NS, random passwords in $SECRETS, the broker's certificate and the Kubernetes Secrets"
else
  umask 077
  kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  if [ ! -f "$SECRETS/passwords.env" ]; then
    # A database that already exists keeps its old password, so new ones would not work.
    if kubectl get pvc data-timescaledb-0 -n "$NS" >/dev/null 2>&1; then
      die "a database volume exists but $SECRETS/passwords.env is gone. Restore it, or delete namespace $NS to start over"
    fi
    {
      for key in DB_PASSWORD NARRATOR_PASSWORD API_KEY DASHBOARD_PASSWORD GRAFANA_PASSWORD; do
        echo "$key=$(new_password)"
      done
      echo "NTFY_TOPIC=restaurant-platform-$(new_password)"
    } > "$SECRETS/passwords.env"
  fi
  # shellcheck disable=SC1091
  . "$SECRETS/passwords.env"
  kubectl create configmap "$MARKER" -n "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

  cat > "$SECRETS/timescaledb.values.yaml" <<EOF
credentials:
  password: "$DB_PASSWORD"
narratorCredentials:
  password: "$NARRATOR_PASSWORD"
EOF
  cat > "$SECRETS/observability.values.yaml" <<EOF
grafana:
  adminPassword: "$GRAFANA_PASSWORD"
alertRelay:
  ntfyTopic: "$NTFY_TOPIC"
EOF

  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  if ! have_secret mosquitto-tls; then
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout "$work/tls.key" -out "$work/tls.crt" \
      -subj "/CN=mosquitto" -addext "subjectAltName=DNS:mosquitto,DNS:mosquitto.$NS.svc.cluster.local,DNS:localhost" 2>/dev/null
    kubectl create secret generic mosquitto-tls -n "$NS" --from-file=tls.crt="$work/tls.crt" --from-file=tls.key="$work/tls.key"
  fi
  if ! have_secret dashboard-api-credentials; then
    printf '%s' "$API_KEY" > "$work/api-key"
    kubectl create secret generic dashboard-api-credentials -n "$NS" --from-file=api-key="$work/api-key"
  fi
  if ! have_secret dashboard-web-htpasswd; then
    printf 'admin:%s\n' "$(printf '%s' "$DASHBOARD_PASSWORD" | openssl passwd -apr1 -stdin)" > "$work/htpasswd"
    kubectl create secret generic dashboard-web-htpasswd -n "$NS" --from-file=.htpasswd="$work/htpasswd"
  fi
  # The database pod refuses to start without this Secret, although backups are not set up here (k8s/harden does that).
  if ! have_secret pgbackrest-minio-credentials; then
    kubectl create secret generic pgbackrest-minio-credentials -n "$NS" \
      --from-literal=access-key=unused --from-literal=secret-key=unused
  fi
fi

step "5. Kafka (Strimzi)"
run helm upgrade --install strimzi "$STRIMZI_CHART" -n "$NS" --wait --timeout 10m
run helm upgrade --install kafka-strimzi k8s/kafka-strimzi -n "$NS" --timeout 5m
run kubectl wait kafka/restaurant-platform-kafka -n "$NS" --for=condition=Ready --timeout=20m

step "6. database, schemas and MQTT broker"
# Only the backup chart's configuration file, which the database pod mounts.
echo "+ helm template k8s/timescaledb-backup (pgbackrest ConfigMap only) | kubectl apply -f -"
[ "$DRY" = 1 ] || helm template timescaledb-backup k8s/timescaledb-backup -n "$NS" \
  --show-only templates/pgbackrest-configmap.yaml | kubectl apply -n "$NS" -f -
run helm upgrade --install timescaledb k8s/timescaledb -n "$NS" -f "$SECRETS/timescaledb.values.yaml" --wait --timeout 20m
run helm upgrade --install phase5-schemas k8s/phase5-schemas -n "$NS" --wait
run env NS="$NS" bash k8s/mosquitto/provision-mqtt-auth.sh
run helm upgrade --install mosquitto k8s/mosquitto -n "$NS" --wait --timeout 5m

step "7. services"
for app in "${APPS[@]}"; do
  extra=()
  [ "$app" = llm-narrator ] && extra=(--set-string "env.OLLAMA_MODEL=$OLLAMA_MODEL")
  run helm upgrade --install "$app" "k8s/$app" -n "$NS" "${extra[@]}" --wait --timeout 10m
done

if [ "$MONITORING" = 1 ]; then
  step "8. monitoring"
  run helm upgrade --install observability k8s/observability -n "$NS" -f "$SECRETS/observability.values.yaml" \
    --wait --timeout 10m
fi

step "9. check"
# A re-run rebuilds images under the same tag, which Helm does not see as a change.
run kubectl rollout restart deployment -n "$NS" -l '!strimzi.io/kind'
run kubectl wait deployment --all -n "$NS" --for=condition=Available --timeout=10m
run kubectl get pods -n "$NS"

cat <<EOF

Installed. To open the dashboard:
  sudo k3s kubectl port-forward -n $NS svc/dashboard-web 8080:80
then browse to http://localhost:8080 and log in as admin. The password is DASHBOARD_PASSWORD in
$PWD/$SECRETS/passwords.env
EOF
if [ "$MONITORING" = 1 ]; then
  echo "Grafana: sudo k3s kubectl port-forward -n $NS svc/grafana 3000:3000  (admin / GRAFANA_PASSWORD, same file)"
fi
