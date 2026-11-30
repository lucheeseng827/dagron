#!/bin/sh
# infra/ci/unlock.sh STACK LOCK_ID
#
# Releases a state lock nobody holds any more: the one a job leaves behind
# when it is killed while it applies (a node lost, an out-of-memory kill).
# Run by the terraform-unlock pipeline, after its approval; never by hand on
# a laptop, so that who released which lock, and why, is on the record.
set -eu
. infra/ci/lib.sh
stack=$1
lock_id=$2
exec 3>&1 1>&2
# Both reach a command line: hold them to what a stack and a lock id are.
case "$stack" in *[!a-z0-9_-]* | "") echo "not a stack name: $stack"; exit 2 ;; esac
case "$lock_id" in *[!A-Za-z0-9_.:-]* | "" | -*) echo "not a lock id: $lock_id"; exit 2 ;; esac
[ -d "$(dir_of "$stack")" ] || { echo "no stack $stack"; exit 2; }

tf_init "$stack"
P=$(mktemp -d)
trap 'rm -rf "$P"' EXIT
# Released already? Its holder may have finished between the request and the
# approval, or the backend dropped a dead holder's lock. A plan that takes the
# lock at once (and lets it go: read-only, nothing refreshed) says so, and
# nothing is forced. One refused for any reason goes on to the release.
if "$TF" -chdir="$(dir_of "$stack")" plan -input=false -no-color -refresh=false -lock-timeout=0s > /dev/null 2> "$P/probe.err"; then
  summary "### \`$stack\`: lock \`$lock_id\` was already released

Nothing held the state's lock by the time this was approved: nothing was forced."
  echo already_released >&3
  exit 0
fi
"$TF" -chdir="$(dir_of "$stack")" force-unlock -force "$lock_id"
summary "### \`$stack\`: lock \`$lock_id\` released"
echo unlocked >&3
