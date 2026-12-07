#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$ROOT/target/kind-row09"
NAME=verdandi-row09
WORKERS="${ROW09_WORKERS:-6}"
GB="${ROW09_DATA_GB:-1}"
PORT="${ROW09_PORT:-30080}"
ROLL_SECS="${ROW09_ROLL_SECS:-1500}"
export KUBECONFIG="$WORK/kubeconfig"
mkdir -p "$WORK" "$ROOT/target/tools"

kind_bin() {
  if [ -x "$ROOT/target/tools/kind" ]; then
    echo "$ROOT/target/tools/kind"
  elif command -v kind >/dev/null; then
    command -v kind
  else
    curl -fsSL -o "$ROOT/target/tools/kind" https://github.com/kubernetes-sigs/kind/releases/latest/download/kind-linux-amd64
    chmod +x "$ROOT/target/tools/kind"
    echo "$ROOT/target/tools/kind"
  fi
}

install_chart() {
  helm "$1" vd "$ROOT/deploy/helm" -f "$ROOT/deploy/kind/values.yaml" \
    --set persistence.size="${GB}Gi" --set image.tag="$2"
}

up() {
  local kind
  kind="$(kind_bin)"
  echo "ROW09 scale: ${WORKERS} workers, ${GB} GB data per node (row text: 6 nodes, 20 GB)"
  {
    echo "kind: Cluster"
    echo "apiVersion: kind.x-k8s.io/v1alpha4"
    echo "nodes:"
    echo "  - role: control-plane"
    for i in $(seq 1 "$WORKERS"); do
      echo "  - role: worker"
      if [ "$i" = 1 ]; then
        echo "    extraPortMappings:"
        echo "      - containerPort: 30080"
        echo "        hostPort: $PORT"
        echo "        listenAddress: 127.0.0.1"
      fi
    done
  } >"$WORK/kind.yaml"
  "$kind" delete cluster --name "$NAME" >/dev/null 2>&1 || true
  docker build -f "$ROOT/deploy/Dockerfile" --build-arg VERSION=row09 -t verdandi:row09 "$ROOT"
  docker tag verdandi:row09 verdandi:row09b
  "$kind" create cluster --name "$NAME" --config "$WORK/kind.yaml" --wait 180s
  "$kind" load docker-image verdandi:row09 verdandi:row09b --name "$NAME"
  local n=0
  for node in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
    kubectl label "$node" "topology.kubernetes.io/zone=z$((n % 3))" --overwrite
    n=$((n + 1))
  done
  kubectl create secret generic verdandi-key \
    --from-literal=key="$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  install_chart install row09
  kubectl apply -f "$ROOT/deploy/kind/nodeport.yaml"
  kubectl rollout status statefulset/vd --timeout=600s
  kubectl get pods -o wide
}

roll() {
  install_chart upgrade row09b
  kubectl rollout status statefulset/vd --timeout="${ROLL_SECS}s"
}

check() {
  local want
  want="$(kubectl get statefulset vd -o jsonpath='{.spec.replicas}')"
  kubectl rollout status statefulset/vd --timeout=60s
  kubectl get pods -o wide
  local status
  status="$(kubectl get statefulset vd -o jsonpath='{.status.readyReplicas} {.status.updatedReplicas} {.status.currentRevision} {.status.updateRevision}')"
  set -- $status
  [ "$1" = "$want" ] && [ "$2" = "$want" ] && [ "$3" = "$4" ] ||
    { echo "ROW09 FAIL: rollout incomplete: ready/updated/current/update = $status, want $want"; exit 1; }
  local images
  images="$(kubectl get pods -l app.kubernetes.io/instance=vd -o jsonpath='{range .items[*]}{.spec.containers[0].image}{"\n"}{end}' | sort | uniq -c)"
  echo "$images"
  [ "$(echo "$images" | wc -l)" = 1 ] && echo "$images" | grep -q "verdandi:row09b" ||
    { echo "ROW09 FAIL: not every pod runs verdandi:row09b"; exit 1; }
  local worst
  worst="$(kubectl get pods -l app.kubernetes.io/instance=vd -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort -n | tail -1)"
  echo "ROW09 max container restarts per pod: $worst"
  [ "$worst" -le 1 ] || { echo "ROW09 FAIL: a pod restarted $worst times"; exit 1; }
  helm history vd
  [ "$(helm history vd -o json | grep -o '"revision"' | wc -l)" = 2 ] &&
    ! helm history vd | grep -qi 'rollback\|failed' ||
    { echo "ROW09 FAIL: helm history shows a rollback or a failed revision"; exit 1; }
  echo "ROW09 CHECK PASS: ${want} of ${want} pods updated and ready, no rollback"
}

down() {
  "$(kind_bin)" delete cluster --name "$NAME"
}

"$1"
