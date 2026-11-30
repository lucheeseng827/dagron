#!/usr/bin/env bash
# The team setup end to end on a throwaway kind cluster: dagron on the
# Kubernetes executor, an S3-compatible store, and a Phase 1 pipeline promoted
# by changing only its input and output to s3:// URLs. Exits 0 when the output
# object is byte-identical to the pipeline's expected output.
#
#   examples/etl/declarative/k8s/kind-e2e.sh          # from the module root
#   CLEAN=1 examples/etl/declarative/k8s/kind-e2e.sh  # and delete the cluster after
#
# Needs docker, kind, kubectl, helm, curl and jq. Builds the step image from the
# checkout unless STEP_CSV_IMAGE names one already present.
#
# Status: written and checked statically (bash -n, `helm template` with
# values-kind.yaml); not yet run end to end. It was written where nested
# Kubernetes cannot start (runc inside kind fails), and the same pipeline was
# verified there through the Docker executor against MinIO instead.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
etl=$(dirname "$here")
module=$(cd "$etl/../../.." && pwd)
CLUSTER=${CLUSTER:-dagron-etl}
NS=${NS:-dagron}
IMAGE=${STEP_CSV_IMAGE:-dagron-step-csv:local}
PORT=${PORT:-18080}
CTX=kind-$CLUSTER
# The chart is terraform/charts/dagron in the source tree, charts/dagron in the mirror.
chart=$module/terraform/charts/dagron
[ -d "$chart" ] || chart=$module/charts/dagron

k() { kubectl --context "$CTX" -n "$NS" "$@"; }
step() { printf '\n== %s\n' "$*"; }

step "cluster $CLUSTER"
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 180s
kubectl --context "$CTX" create namespace "$NS" --dry-run=client -o yaml | kubectl --context "$CTX" apply -f -

step "step image $IMAGE"
docker image inspect "$IMAGE" >/dev/null 2>&1 || make -C "$module" etl-image STEP_CSV_IMAGE="$IMAGE"
kind load docker-image "$IMAGE" --name "$CLUSTER"

step "S3-compatible store, samples in s3://etl/samples/"
k apply -f "$here/minio.yaml"
k rollout status deploy/minio --timeout 180s
pod=$(k get pod -l app=minio -o jsonpath='{.items[0].metadata.name}')
k cp "$etl/samples" "$pod:/tmp/samples"
k exec "$pod" -- sh -c '
  until mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do sleep 1; done
  mc mb --ignore-existing local/etl >/dev/null
  mc cp --quiet --recursive /tmp/samples/ local/etl/samples/ >/dev/null'

step "dagron (chart, Kubernetes executor)"
helm upgrade --install dagron "$chart" --kube-context "$CTX" -n "$NS" \
  -f "$here/values-kind.yaml" --wait --timeout 10m

step "the API on localhost:$PORT"
k port-forward svc/dagron-api "$PORT:8080" >/dev/null 2>&1 &
forward=$!
trap 'kill $forward 2>/dev/null || true' EXIT
export API=http://localhost:$PORT STEP_CSV_IMAGE=$IMAGE

step "etl-library (s3-compatible) and the pipelines, saved as on a laptop"
LIBRARY=libraries/s3-compatible.yaml "$etl/etl.sh" load

step "orders-clean, promoted: only its input and output change"
"$etl/etl.sh" run orders-clean \
  input=s3://etl/samples/orders_clean/input.csv \
  output=s3://etl/out/orders_clean.csv

step "the output object against the expected output"
if k exec "$pod" -- mc cat local/etl/out/orders_clean.csv | cmp - "$etl/samples/orders_clean/expected.csv"; then
  echo "PASS: s3://etl/out/orders_clean.csv is byte-identical to samples/orders_clean/expected.csv"
else
  echo "FAIL: the output differs from samples/orders_clean/expected.csv" >&2
  exit 1
fi

if [ "${CLEAN:-}" = 1 ]; then
  step "delete cluster $CLUSTER"
  kind delete cluster --name "$CLUSTER"
fi
