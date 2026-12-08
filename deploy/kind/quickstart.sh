#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

NAME="${QUICKSTART_NAME:-verdandi-quickstart}"
PORT="${QUICKSTART_PORT:-30080}"
KEEP="${QUICKSTART_KEEP:-0}"
TIMEOUT="${QUICKSTART_TIMEOUT:-300}"
IMAGE="${QUICKSTART_IMAGE:-verdandi:quickstart}"
STARTED="$(date +%s)"
CREATED=0
PHASE=tools
TIMEOUT_DEADLINE=0
DEADLINE=0
REMAINING=0

phase_line() {
  local now
  now=$(date +%s)
  echo "quickstart: cluster=${PH_CLUSTER:-$((now - STARTED))}s image=${PH_IMAGE:-0}s install=${PH_INSTALL:-0}s settle=${PH_SETTLE:-0}s publish=${PH_PUBLISH:-0}s take=${PH_TAKE:-0}s"
}

fail() {
  phase_line >&2
  echo "quickstart: failed phase=$PHASE" >&2
  echo "QUICKSTART FAIL: $*" >&2
  if [ "$CREATED" = 1 ]; then
    echo "quickstart: kept cluster $NAME" >&2
    echo "quickstart: delete it with: kind delete cluster --name $NAME" >&2
  fi
  exit 1
}

remaining() {
  REMAINING=$((DEADLINE - $(date +%s)))
  [ "$REMAINING" -gt 0 ] || fail "budget exhausted"
}

kind_bin() {
  if [ -x "$ROOT/target/tools/kind" ]; then
    KIND="$ROOT/target/tools/kind"
    return
  fi
  if command -v kind >/dev/null 2>&1; then
    KIND="$(command -v kind)"
    return
  fi
  command -v curl >/dev/null 2>&1 || fail "curl is missing"
  local arch
  case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64) arch=arm64 ;;
    *) fail "unsupported architecture: $(uname -m)" ;;
  esac
  local part="$ROOT/target/tools/kind.part"
  mkdir -p "$ROOT/target/tools"
  curl -fsSL --max-time 120 -o "$part" \
    "https://github.com/kubernetes-sigs/kind/releases/latest/download/kind-linux-$arch" ||
    fail "kind download failed"
  chmod +x "$part"
  mv "$part" "$ROOT/target/tools/kind"
  KIND="$ROOT/target/tools/kind"
}

trap 'fail "command failed at line $LINENO"' ERR

case "$TIMEOUT" in
  '' | *[!0-9]*) fail "QUICKSTART_TIMEOUT must be digits, got: $TIMEOUT" ;;
esac
case "$PORT" in
  '' | *[!0-9]*) fail "QUICKSTART_PORT must be 1..65535, got: $PORT" ;;
esac
[ "$PORT" -ge 1 ] && [ "$PORT" -le 65535 ] || fail "QUICKSTART_PORT must be 1..65535, got: $PORT"
case "$IMAGE" in
  *:*) ;;
  *) fail "QUICKSTART_IMAGE must be name:tag, got: $IMAGE" ;;
esac
REPO="${IMAGE%:*}"
TAG="${IMAGE##*:}"
[ -n "$REPO" ] || fail "QUICKSTART_IMAGE must be name:tag, got: $IMAGE"
[ -n "$TAG" ] || fail "QUICKSTART_IMAGE must be name:tag, got: $IMAGE"
case "$TAG" in
  */*) fail "QUICKSTART_IMAGE tag must not contain '/': $IMAGE" ;;
esac
TIMEOUT_DEADLINE=$((STARTED + TIMEOUT))
DEADLINE=$TIMEOUT_DEADLINE

for tool in docker helm kubectl curl; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "QUICKSTART NOT RUN: $tool missing"
    exit 3
  fi
done

kind_bin
[ -x "$KIND" ] || fail "kind is not executable"

PHASE=cluster
EXISTING="$("$KIND" get clusters 2>/dev/null || true)"
if printf '%s\n' "$EXISTING" | grep -Fxq "$NAME"; then
  echo "quickstart: deleting existing cluster $NAME" >&2
fi
"$KIND" delete cluster --name "$NAME" >/dev/null 2>&1 || true

mkdir -p "$ROOT/target"
CONFIG="$ROOT/target/quickstart-$NAME-kind.yaml"
{
  echo "kind: Cluster"
  echo "apiVersion: kind.x-k8s.io/v1alpha4"
  echo "nodes:"
  echo "  - role: control-plane"
  for i in 1 2 3; do
    echo "  - role: worker"
    if [ "$i" = 1 ]; then
      echo "    extraPortMappings:"
      echo "      - containerPort: 30080"
      echo "        hostPort: $PORT"
      echo "        listenAddress: 127.0.0.1"
    fi
  done
} >"$CONFIG"

remaining
"$KIND" create cluster --name "$NAME" --config "$CONFIG" --wait "${REMAINING}s"
CREATED=1
T_CLUSTER="$(date +%s)"
PH_CLUSTER=$((T_CLUSTER - STARTED))

PHASE=image
docker build -f deploy/Dockerfile --build-arg VERSION=quickstart -t "$IMAGE" .
"$KIND" load docker-image "$IMAGE" --name "$NAME"
T_IMAGE="$(date +%s)"
PH_IMAGE=$((T_IMAGE - T_CLUSTER))

PHASE=install
if [ -x "$ROOT/target/release/verdandi" ]; then
  VD="$ROOT/target/release/verdandi"
elif [ -x "$ROOT/target/debug/verdandi" ]; then
  VD="$ROOT/target/debug/verdandi"
elif command -v verdandi >/dev/null; then
  VD="$(command -v verdandi)"
else
  VD=""
fi

if [ -n "$VD" ]; then
  GEN="$("$VD" keygen)"
else
  GEN="$(docker run --rm "$IMAGE" keygen)"
fi
CLUSTER_KEY="$(printf '%s\n' "$GEN" | sed -n 's/^VERDANDI_CLUSTER_KEY=//p' | head -1)"
TOKEN="$(printf '%s\n' "$GEN" | sed -n 's/^admin token: //p' | head -1)"
[ -n "$CLUSTER_KEY" ] || fail "keygen printed no key"
[ -n "$TOKEN" ] || fail "keygen printed no admin token"
kubectl create secret generic verdandi-key --from-literal=key="$CLUSTER_KEY" >/dev/null

WORKERS=0
for node in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
  kubectl label "$node" "topology.kubernetes.io/zone=z$WORKERS" --overwrite >/dev/null
  WORKERS=$((WORKERS + 1))
done
[ "$WORKERS" = 3 ] || fail "want 3 workers, found $WORKERS"

helm install vd "$ROOT/deploy/helm" -f "$ROOT/deploy/kind/values.yaml" \
  --set replicas=3 --set image.repository="$REPO" --set image.tag="$TAG" \
  --set image.pullPolicy=Never --set clusterKey.secretName=verdandi-key >/dev/null
kubectl apply -f "$ROOT/deploy/kind/nodeport.yaml" >/dev/null
remaining
kubectl rollout status statefulset/vd --timeout="${REMAINING}s"
T_INSTALL="$(date +%s)"
PH_INSTALL=$((T_INSTALL - T_IMAGE))
kubectl get pods -o wide

PHASE=access
HOST_URL="http://127.0.0.1:$PORT"
HOST_END=$(( $(date +%s) + 15 ))
[ "$HOST_END" -gt "$DEADLINE" ] && HOST_END=$DEADLINE
BASE=
VIA=
while [ "$(date +%s)" -lt "$HOST_END" ]; do
  if curl -fsS --max-time 5 "$HOST_URL/readyz" >/dev/null 2>&1; then
    BASE="$HOST_URL"
    VIA=host
    break
  fi
  sleep 1
done

if [ -z "$BASE" ]; then
  NODE_IPS="$(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o wide --no-headers |
    awk '$2 == "Ready" {print $6}')"
  [ -n "$NODE_IPS" ] || fail "the service did not answer at $HOST_URL/readyz and no Ready worker exists"
  NODE_URLS=""
  for ip in $NODE_IPS; do
    NODE_URLS="$NODE_URLS http://$ip:30080/readyz"
  done
  while [ -z "$BASE" ]; do
    for ip in $NODE_IPS; do
      if curl -fsS --max-time 5 "http://$ip:30080/readyz" >/dev/null 2>&1; then
        BASE="http://$ip:30080"
        VIA=node
        break
      fi
      [ "$(date +%s)" -ge "$DEADLINE" ] &&
        fail "the service is not ready at $HOST_URL/readyz or$NODE_URLS within ${TIMEOUT}s"
    done
    [ -n "$BASE" ] && break
    [ "$(date +%s)" -ge "$DEADLINE" ] &&
      fail "the service is not ready at $HOST_URL/readyz or$NODE_URLS within ${TIMEOUT}s"
    sleep 1
  done
fi

PHASE=settle
NONCE="quickstart-$(date +%s)-$$"
KEY="quickstart-$NONCE"
SETTLE_START="$(date +%s)"
SETTLE_END=$((SETTLE_START + 45))
[ "$SETTLE_END" -gt "$DEADLINE" ] && SETTLE_END=$DEADLINE
STREAK=0
ACK=unknown
while :; do
  STATUS="$(curl -fsS --max-time 15 -H "Authorization: Bearer $TOKEN" "$BASE/" 2>/dev/null || true)"
  ACK="$(printf '%s' "$STATUS" | sed -n 's/.*"ack_count":\([0-9][0-9]*\).*/\1/p')"
  if [ -n "$ACK" ] && [ "$ACK" -ge 2 ]; then
    STREAK=$((STREAK + 1))
  else
    STREAK=0
  fi
  SETTLE_ELAPSED=$(( $(date +%s) - SETTLE_START ))
  if [ "$STREAK" -ge 3 ] && [ "$SETTLE_ELAPSED" -ge 5 ]; then
    break
  fi
  if [ "$(date +%s)" -ge "$SETTLE_END" ]; then
    fail "settle timed out after ${SETTLE_ELAPSED}s: ack_count=${ACK:-unknown} streak=$STREAK"
  fi
  sleep 2
done
PH_SETTLE=$(( $(date +%s) - T_INSTALL ))

PHASE=publish
PUB_START="$(date +%s)"
PUB_END=$((PUB_START + 30))
[ "$PUB_END" -gt "$DEADLINE" ] && PUB_END=$DEADLINE
PUB_FILE="$ROOT/target/quickstart-$NAME-publish.json"
PUB=
PUB_CODE=
PUB_503=0
while :; do
  : >"$PUB_FILE"
  PUB_CODE="$(curl -sS --max-time 15 -o "$PUB_FILE" -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $KEY" \
    -H 'Content-Type: application/json' --data "{\"hello\":\"$NONCE\"}" \
    "$BASE/s/quickstart" 2>/dev/null || true)"
  PUB="$(cat "$PUB_FILE" 2>/dev/null || true)"
  [ "$PUB_CODE" = 503 ] && PUB_503=1
  if { [ "$PUB_CODE" = 201 ] || [ "$PUB_CODE" = 200 ]; } && printf '%s' "$PUB" | grep -q '"ids"'; then
    break
  fi
  if [ "$(date +%s)" -ge "$PUB_END" ]; then
    fail "publish failed after $(( $(date +%s) - PUB_START ))s with ${PUB_CODE:-no-status}: $PUB"
  fi
  sleep 1
done
PH_PUBLISH=$(( $(date +%s) - PUB_START ))

PHASE=take
TAKE_START="$(date +%s)"
TAKE_LIMIT=60
[ "$PUB_503" = 1 ] && TAKE_LIMIT=150
TAKE_END=$((TAKE_START + TAKE_LIMIT))
[ "$TAKE_END" -gt "$DEADLINE" ] && TAKE_END=$DEADLINE
TAKEN=
while :; do
  TAKEN="$(curl -sS --max-time 20 -H "Authorization: Bearer $TOKEN" \
    "$BASE/s/quickstart?group=quickstart&wait=5" 2>/dev/null || true)"
  if printf '%s' "$TAKEN" | grep -Eq "\"hello\"[[:space:]]*:[[:space:]]*\"$NONCE\""; then
    break
  fi
  if [ "$(date +%s)" -ge "$TAKE_END" ]; then
    fail "take did not return $NONCE after $(( $(date +%s) - TAKE_START ))s: $TAKEN"
  fi
  sleep 2
done

RECEIPT="$(printf '%s\n' "$TAKEN" | sed -n 's/.*"receipt":"\([^"]*\)".*/\1/p' | head -1)"
[ -n "$RECEIPT" ] || fail "take reply has no receipt: $TAKEN"
ACK_START="$(date +%s)"
ACK_END=$((ACK_START + 10))
while :; do
  ACK_CODE="$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' -X DELETE \
    -H "Authorization: Bearer $TOKEN" "$BASE/r/$RECEIPT" 2>/dev/null || true)"
  case "$ACK_CODE" in
    2*) break ;;
    404 | 409) break ;;
    5*) ;;
    *) fail "ack failed with ${ACK_CODE:-no-status}" ;;
  esac
  if [ "$(date +%s)" -ge "$ACK_END" ]; then
    fail "ack failed with ${ACK_CODE:-no-status} after $(( $(date +%s) - ACK_START ))s"
  fi
  sleep 1
done

AFTER="$(curl -sS --max-time 10 -H "Authorization: Bearer $TOKEN" \
  "$BASE/s/quickstart?group=quickstart&wait=5" 2>/dev/null || true)"
if printf '%s' "$AFTER" | grep -Fq "$NONCE"; then
  sleep 1
  AFTER="$(curl -sS --max-time 10 -H "Authorization: Bearer $TOKEN" \
    "$BASE/s/quickstart?group=quickstart&wait=5" 2>/dev/null || true)"
  if printf '%s' "$AFTER" | grep -Fq "$NONCE"; then
    fail "the acked row $NONCE is still visible: $AFTER"
  fi
fi
PH_TAKE=$(( $(date +%s) - TAKE_START ))

NODES="$(kubectl get nodes --no-headers | awk 'END {print NR}')"
[ "$(date +%s)" -gt "$TIMEOUT_DEADLINE" ] && fail "budget exhausted before the success line"
PHASE=done
ELAPSED=$(( $(date +%s) - STARTED ))
phase_line
echo "QUICKSTART seconds=$ELAPSED published=1 taken=1 workers=$WORKERS nodes=$NODES via=$VIA"
if [ "$KEEP" != 1 ]; then
  "$KIND" delete cluster --name "$NAME" >/dev/null 2>&1 || true
  if "$KIND" get clusters 2>/dev/null | grep -Fxq "$NAME"; then
    echo "quickstart: WARNING: cluster $NAME remains; delete it with: kind delete cluster --name $NAME" >&2
  fi
fi
exit 0
