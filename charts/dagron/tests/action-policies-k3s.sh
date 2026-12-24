#!/bin/sh
# A live check of the chart's action admission policies (`actions.rbac` with
# `actions.admissionPolicy.enabled`), on a throwaway k3s in a container:
#
#   - each class account's denied patches are denied, and its allowed ones
#     pass (the rollback account changes a container's image and env literal
#     values, and none of the fields the policy holds; the restart account
#     changes restartedAt on a Deployment, a StatefulSet and a DaemonSet, and
#     none of their own spec: replicas, strategy, volumeClaimTemplates and
#     the rest); an admin is not held;
#   - the hook-copy scheme: a patch the rollback policy denies is tried over
#     and over through an upgrade (excludedNamespaces changed), a
#     `helm rollback` and an uninstall, and is never let through; the
#     upgrade and the rollback carry the new and the old policy; uninstall
#     removes the grants and keeps the `.hook` copies.
#
# Run from anywhere:
#   ENGINE=docker sh terraform/charts/dagron/tests/action-policies-k3s.sh
# ENGINE must run a privileged container (podman: its rootful connection,
# e.g. ENGINE="podman -c podman-machine-default-root"). It exits non-zero on
# the first check that does not hold, and removes its container either way.
set -eu
ENGINE=${ENGINE:-docker}
K3S_IMAGE=${K3S_IMAGE:-docker.io/rancher/k3s:v1.31.14-k3s1}
HELM_IMAGE=${HELM_IMAGE:-docker.io/alpine/helm:3.16.4}
CHART_DIR=${CHART_DIR:-$(cd "$(dirname "$0")/.." && pwd)}
NAME=dagron-action-policies-$$
WORK=$(mktemp -d)
trap '$ENGINE rm -f -v "$NAME" >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

$ENGINE run -d --name "$NAME" --privileged "$K3S_IMAGE" server \
  --disable traefik --disable metrics-server --disable servicelb >/dev/null
helm_box=$($ENGINE create "$HELM_IMAGE")
$ENGINE cp "$helm_box:/usr/bin/helm" "$WORK/helm"
$ENGINE rm "$helm_box" >/dev/null
$ENGINE exec "$NAME" mkdir -p /w
$ENGINE cp "$WORK/helm" "$NAME:/w/helm"
$ENGINE cp "$CHART_DIR" "$NAME:/w/dagron"
$ENGINE exec "$NAME" chmod +x /w/helm

$ENGINE exec -i "$NAME" sh -s <<'INNER'
set -u
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
K=kubectl; H=/w/helm; FAILED=0
until $K get --raw /readyz >/dev/null 2>&1; do sleep 2; done
until $K get sa default -n default >/dev/null 2>&1; do sleep 2; done
$K create ns app >/dev/null
# The engine never runs here (this checks the admission policies alone, and
# waits on no pod of the release), but `actions.rbac` renders only for an
# engine image known to hold action accounts to intents' runs. A version tag
# before 0.13.0 fails whatever is said, and 0.13.0 is not published yet, so
# the engine is named by a tag that is no version (nothing pulls it), with
# the operator's word for it.
SET="--set engine.executor=k8s --set actions.rbac=true \
  --set engine.image=mancube/dagron-engine:k3s-policy-test --set actions.provenanceCapableImages=true \
  --set actions.namespaces[0]=app --set actions.classes={k8s.restart,k8s.scale,k8s.rollback,k8s.cordon-drain} \
  --set actions.admissionPolicy.enabled=true"
$H install t /w/dagron -n ns --create-namespace $SET >/dev/null || { echo "FAIL install"; exit 1; }
cat <<Y | $K apply -n app -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 0
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers: [{name: c, image: nginx:1, env: [{name: A, value: "1"}]}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  replicas: 0
  serviceName: db
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec:
      containers: [{name: c, image: nginx:1}]
  volumeClaimTemplates:
    - metadata: {name: data}
      spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: apps/v1
kind: DaemonSet
metadata: {name: agent}
spec:
  selector: {matchLabels: {app: agent}}
  template:
    metadata: {labels: {app: agent}}
    spec:
      nodeSelector: {no-such-node: "true"}
      containers: [{name: c, image: nginx:1}]
Y
sleep 2
RB="--as=system:serviceaccount:ns:dagron-action-k8s-rollback"
RS="--as=system:serviceaccount:ns:dagron-action-k8s-restart"
DR="--as=system:serviceaccount:ns:dagron-action-k8s-cordon-drain"
t() { # name allow|deny --as patch [object]
  obj=${5:-deploy/web -n app}
  out=$($K patch $obj $3 --type=strategic -p "$4" 2>&1); rc=$?
  if [ "$2" = allow ] && [ $rc -eq 0 ]; then echo "ok   $1"
  elif [ "$2" = deny ] && [ $rc -ne 0 ] && echo "$out" | grep -q ValidatingAdmissionPolicy; then echo "ok   $1 (denied)"
  elif [ "$2" = refused ] && [ $rc -ne 0 ]; then echo "ok   $1 (refused: $(echo "$out" | cut -c1-90))"
  else echo "FAIL $1: $out"; FAILED=1; fi
}
C='{"spec":{"template":{"spec":{"containers":[{"name":"c",'
t rollback-image allow "$RB" "${C}\"image\":\"nginx:2\"}]}}}}"
t rollback-env-literal allow "$RB" "${C}\"env\":[{\"name\":\"A\",\"value\":\"2\"}]}]}}}}"
t rollback-secret-env deny "$RB" "${C}\"env\":[{\"name\":\"S\",\"valueFrom\":{\"secretKeyRef\":{\"name\":\"s\",\"key\":\"k\"}}}]}]}}}}"
t rollback-envFrom deny "$RB" "${C}\"envFrom\":[{\"secretRef\":{\"name\":\"s\"}}]}]}}}}"
t rollback-nodeName deny "$RB" '{"spec":{"template":{"spec":{"nodeName":"n1"}}}}'
t rollback-dnsPolicy deny "$RB" '{"spec":{"template":{"spec":{"dnsPolicy":"Default"}}}}'
t rollback-annotation deny "$RB" '{"spec":{"template":{"metadata":{"annotations":{"vault.hashicorp.com/agent-inject":"true"}}}}}'
t rollback-replicas deny "$RB" '{"spec":{"replicas":3}}'
t rollback-new-container deny "$RB" '{"spec":{"template":{"spec":{"containers":[{"name":"d","image":"busybox"}]}}}}'
t restart-restartedAt allow "$RS" '{"spec":{"template":{"metadata":{"annotations":{"kubectl.kubernetes.io/restartedAt":"now"}}}}}'
t restart-image deny "$RS" "${C}\"image\":\"nginx:3\"}]}}}}"
# The workload's own spec is held too, for each kind the restart account
# patches.
t restart-replicas deny "$RS" '{"spec":{"replicas":3}}'
t restart-strategy deny "$RS" '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}'
t restart-paused deny "$RS" '{"spec":{"paused":true}}'
R='{"spec":{"template":{"metadata":{"annotations":{"kubectl.kubernetes.io/restartedAt":"now"}}}}}'
t restart-sts-restartedAt allow "$RS" "$R" "statefulset/db -n app"
t restart-sts-replicas deny "$RS" '{"spec":{"replicas":3}}' "statefulset/db -n app"
t admin-sts-replicas allow "" '{"spec":{"replicas":1}}' "statefulset/db -n app"
t restart-sts-scale-to-zero deny "$RS" '{"spec":{"replicas":0}}' "statefulset/db -n app"
t restart-sts-updateStrategy deny "$RS" '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}' "statefulset/db -n app"
# Kubernetes 1.31 refuses a change to volumeClaimTemplates itself, before
# the policy is asked (which holds it as well, for a release that lets it).
t restart-sts-volumeClaimTemplates refused "$RS" '{"spec":{"volumeClaimTemplates":[{"metadata":{"name":"data"},"spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"2Gi"}}}}]}}' "statefulset/db -n app"
t restart-ds-restartedAt allow "$RS" "$R" "daemonset/agent -n app"
t restart-ds-annotation deny "$RS" '{"metadata":{"annotations":{"x":"y"}}}' "daemonset/agent -n app"
t restart-ds-updateStrategy deny "$RS" '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}' "daemonset/agent -n app"
t restart-ds-minReadySeconds deny "$RS" '{"spec":{"minReadySeconds":5}}' "daemonset/agent -n app"
NODE=$($K get node -o name | head -1)
t drain-cordon allow "$DR" '{"spec":{"unschedulable":true}}' "$NODE"
t drain-taint deny "$DR" '{"spec":{"taints":[{"key":"x","effect":"NoSchedule"}]}}' "$NODE"
t admin-nodeName allow "" '{"spec":{"template":{"spec":{"nodeName":"n1"}}}}'

# A denied patch tried throughout each step: any success is a moment with
# no enforcement.
loop() { : > /w/loop.log; while [ ! -f /w/stop ]; do
  if $K patch deploy web -n app $RB -p '{"spec":{"template":{"spec":{"hostname":"h"}}}}' >/dev/null 2>&1
  then echo ALLOWED >> /w/loop.log; else echo denied >> /w/loop.log; fi; done; }
guarded() { # step command...
  step=$1; shift
  rm -f /w/stop; loop & L=$!; sleep 2; "$@" >/dev/null 2>&1 || { echo "FAIL $step did not run"; FAILED=1; }
  sleep 2; touch /w/stop; wait $L
  if grep -q ALLOWED /w/loop.log; then echo "FAIL a denied patch went through"; FAILED=1
  else echo "ok   enforcement held ($(wc -l < /w/loop.log) tries)"; fi
}
excluded() { $K get validatingadmissionpolicy "$1" -o jsonpath='{.spec.variables[0].expression}'; }
echo "upgrade:"; guarded upgrade $H upgrade t /w/dagron -n ns $SET \
  --set actions.admissionPolicy.excludedNamespaces[0]=kube-system --set actions.admissionPolicy.excludedNamespaces[1]=other
for p in ns.t.dagron-action-cordon-drain ns.t.dagron-action-cordon-drain.hook; do
  [ "$(excluded $p)" = '["kube-system","other"]' ] && echo "ok   $p upgraded" || { echo "FAIL $p: $(excluded $p)"; FAILED=1; }
done
echo "rollback:"; guarded rollback $H rollback t 1 -n ns
for p in ns.t.dagron-action-cordon-drain ns.t.dagron-action-cordon-drain.hook; do
  [ "$(excluded $p)" = '["kube-system"]' ] && echo "ok   $p rolled back" || { echo "FAIL $p: $(excluded $p)"; FAILED=1; }
done
echo "uninstall:"; guarded uninstall $H uninstall t -n ns
grants=$($K get sa,role,rolebinding,clusterrole,clusterrolebinding -A 2>/dev/null | grep -c dagron-action)
hooks=$($K get validatingadmissionpolicy -o name | grep -c '\.hook$')
[ "$grants" = 0 ] && [ "$hooks" = 3 ] && echo "ok   grants gone, 3 hook copies kept" \
  || { echo "FAIL grants left $grants, hook copies $hooks"; FAILED=1; }
exit $FAILED
INNER
