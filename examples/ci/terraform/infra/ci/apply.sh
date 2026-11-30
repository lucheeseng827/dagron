#!/bin/sh
# infra/ci/apply.sh STACK
#
# Applies the plan its approver approved, and no other: the plan job's
# artifacts are fetched, checked against the digests the approval pinned
# (`review_STACK/approved.sha256`), decrypted, and applied. Apply's
# `Outputs:` are cut from the log as it streams.
set -eu
. infra/ci/lib.sh
stack=$1
exec 3>&1 1>&2
: "${TF_PLAN_KEY:?the apply needs TF_PLAN_KEY, a secret of its environment}"

P=$(mktemp -d)
trap 'rm -rf "$P"' EXIT
mkdir -p "$P/plan_$stack" "$P/review_$stack"
artifact_get "review_$stack/approved.sha256" "$P/review_$stack/approved.sha256"
artifact_get "plan_$stack/tfplan.enc" "$P/plan_$stack/tfplan.enc"
artifact_get "plan_$stack/tfgraph.json" "$P/plan_$stack/tfgraph.json"
# Refuse anything but the bytes the approver approved: the approval must pin
# the plan itself (`sha256sum -c` checks only the files it lists), and every
# file it lists must match.
grep -q "  plan_$stack/tfplan.enc\$" "$P/review_$stack/approved.sha256" || {
  echo "the approval does not pin plan_$stack/tfplan.enc: refused"
  exit 1
}
(cd "$P" && sha256sum -c "review_$stack/approved.sha256")
decrypt "$P/plan_$stack/tfplan.enc" "$P/tfplan"

tf_init "$stack"
# Its progress streams to the log through a filter that cuts `Outputs:`.
# The filter ignores a cancel's SIGTERM: it reads until terraform is done.
mkfifo "$P/out"
(trap '' TERM INT; exec awk '/^Outputs:/ { cut = 1 } !cut { print; fflush() }' < "$P/out") &
filter=$!
set +e
tf_run "$P/out" "$P/apply.err" -chdir="$(dir_of "$stack")" apply -input=false -no-color -lock-timeout="$LOCK_TIMEOUT" "$P/tfplan"
rc=$TF_RC
wait "$filter"
set -e
cat "$P/apply.err"
if [ "$rc" = 0 ]; then
  echo applied >&3
  exit 0
fi
lock_failure "$stack" "$P/apply.err"
if grep -q "Saved plan is stale" "$P/apply.err"; then
  summary "### \`$stack\`: not applied: the state changed after the plan was approved

Something applied to this stack between the plan and now (a peer's apply,
another run), so the approved plan no longer describes what would happen, and
terraform refused it. Nothing was changed. Run the pipeline again: it plans
anew, and that plan needs its own approval."
  exit 3
fi
exit "$rc"
