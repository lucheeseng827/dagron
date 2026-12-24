#!/bin/sh
# A render check (helm template, no cluster) of the chart's guard on
# `actions.rbac`: the class accounts render only for an engine image from
# the release with the provenance check (0.13.0) or later.
#
#   - a version tag before it fails, whatever actions.provenanceCapableImages says;
#   - a version tag at or after it (a release candidate too) renders;
#   - a tag that is no version (latest, a digest) fails;
#   - the same with actions.provenanceCapableImages=true renders;
#   - a tag beside a digest is judged as the tag.
#
# Not run by CI: run it by hand after a change to the chart's actions or
# image values, and before a release (docs/RELEASE.md, "Cutting a release").
# Run from anywhere (helm in a container; ENGINE is docker or podman; on
# Windows with Git Bash, CHART_DIR="$(pwd -W)" from the chart and
# MSYS_NO_PATHCONV=1):
#   ENGINE=docker sh terraform/charts/dagron/tests/actions-provenance-render.sh
# It exits non-zero on the first case that does not hold.
set -eu
ENGINE=${ENGINE:-docker}
HELM_IMAGE=${HELM_IMAGE:-docker.io/alpine/helm:3.16.4}
CHART_DIR=${CHART_DIR:-$(cd "$(dirname "$0")/.." && pwd)}

render() {
  $ENGINE run --rm -v "$CHART_DIR:/c/dagron:ro" "$HELM_IMAGE" template t /c/dagron \
    --set engine.executor=k8s --set actions.rbac=true \
    --set 'actions.classes={k8s.scale}' --set 'actions.namespaces[0]=app' "$@" 2>&1
}

expect() {
  want=$1; shift
  if out=$(render "$@") && printf '%s' "$out" | grep -q 'dagron-action-k8s-scale'; then
    got=renders
  else
    got=fails
  fi
  if [ "$got" != "$want" ]; then
    echo "FAIL: $* $got, wanted it to $want" >&2
    printf '%s\n' "$out" | grep -m1 '^Error' >&2 || true
    exit 1
  fi
  echo "ok: $* $got"
}

expect fails   --set engine.image=mancube/dagron-engine:0.12.1  # stale-pin: ok (a tag from before 0.13.0, on purpose)
expect fails   --set engine.image=mancube/dagron-engine:0.12.1 --set actions.provenanceCapableImages=true  # stale-pin: ok (a tag from before 0.13.0, on purpose)
expect renders --set engine.image=mancube/dagron-engine:0.13.0
expect renders --set engine.image=mancube/dagron-engine:0.13.0-rc.1
expect fails   --set engine.image=mancube/dagron-engine:latest
expect fails   --set engine.image=mancube/dagron-engine@sha256:0000000000000000000000000000000000000000000000000000000000000000
expect renders --set engine.image=mancube/dagron-engine:latest --set actions.provenanceCapableImages=true
expect renders --set engine.image=mancube/dagron-engine@sha256:0000000000000000000000000000000000000000000000000000000000000000 --set actions.provenanceCapableImages=true
# A tag beside a digest is judged as the tag: an old one fails whatever is
# said, a new one renders.
expect fails   --set engine.image=mancube/dagron-engine:0.12.1@sha256:0000000000000000000000000000000000000000000000000000000000000000  # stale-pin: ok (a tag from before 0.13.0, on purpose)
expect fails   --set engine.image=mancube/dagron-engine:0.12.1@sha256:0000000000000000000000000000000000000000000000000000000000000000 --set actions.provenanceCapableImages=true  # stale-pin: ok (a tag from before 0.13.0, on purpose)
expect renders --set engine.image=mancube/dagron-engine:0.13.0@sha256:0000000000000000000000000000000000000000000000000000000000000000
# A registry with a port is not a tag.
expect fails   --set engine.image=registry.local:5000/dagron-engine@sha256:0000000000000000000000000000000000000000000000000000000000000000
expect renders --set engine.image=registry.local:5000/dagron-engine:0.13.0
echo "all cases hold"
