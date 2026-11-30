#!/bin/sh
# infra/ci/plan.sh STACK MODE [PATH...]
#
# Plans one stack. MODE `pr`: a speculative plan, nothing kept but the graph.
# MODE `deploy`: the plan the apply job will run, kept encrypted. PATH: more
# paths whose change means this stack must be planned (a stack whose outputs
# it reads).
#
# stdout is the job's output, one word: `changes`, `no_changes`, or (a pull
# request only) `unchanged`: nothing it is built from changed, so it was not
# planned. A deploy plans every stack: main is the desired state, and a stack
# a commit did not touch may still differ from it (an earlier deploy that was
# rejected, timed out or failed). `no_changes` then skips its approval.
# Everything else goes to the job's log, and no value of the plan reaches it.
set -eu
. infra/ci/lib.sh
stack=$1
mode=$2
shift 2
exec 3>&1 1>&2

if [ "$mode" = pr ] && ! changed "$stack" "$@"; then
  summary "### \`$stack\`: not planned

Nothing it is built from changed in this pull request."
  echo unchanged >&3
  exit 0
fi

P=$(mktemp -d)
trap 'rm -rf "$P"' EXIT
dir=$(dir_of "$stack")
tf_init "$stack"

lock=-lock-timeout=$LOCK_TIMEOUT
[ "$mode" = pr ] && lock=-lock=false
set +e
# The plan's text is every value in the clear: not into the log. Its
# diagnostics are, after it ends, read first for a lock it was blocked by.
tf_run /dev/null "$P/plan.err" -chdir="$dir" plan -input=false -no-color $lock -detailed-exitcode -out="$P/tfplan"
rc=$TF_RC
cat "$P/plan.err"
set -e
[ "$rc" = 0 ] || [ "$rc" = 2 ] || lock_failure "$stack" "$P/plan.err"
case "$rc" in
  0)
    summary "### \`$stack\`: no changes"
    echo no_changes >&3
    exit 0
    ;;
  2) ;;
  *) exit "$rc" ;;
esac

# The graph, each resource's change with values masked. The plan's JSON holds
# them in the clear: captured, piped, never written.
plan_json=$("$TF" -chdir="$dir" show -json "$P/tfplan")
"$TF" -chdir="$dir" graph > "$P/graph.dot" 2>/dev/null || : > "$P/graph.dot"
printf '%s' "$plan_json" | dagron-step-tf graph --dot "$P/graph.dot" > "$P/tfgraph.json"
artifact_put tfgraph.json "$P/tfgraph.json"
summary_of "$stack" "$P/tfgraph.json"

# A deploy destroys only what main removed. A resource in the state and in no
# configuration whose block main's history never held was made outside the
# repository (a peer's apply from a laptop): destroying it to match main is
# never what was reviewed. Refused, unless the run says
# TF_ALLOW_UNMANAGED_DESTROY=1. Its history, not this commit's diff: a block
# deleted by an earlier commit whose deploy did not finish is still main's
# removal. (The checkout is full, `depth: 0`, so the history is there.)
if [ "$mode" = deploy ] && [ "${TF_ALLOW_UNMANAGED_DESTROY:-0}" != 1 ]; then
  outside=""
  # One address to a line, read whole: a for_each key may hold a space
  # (`aws_vpc.main["east zone"]`). From a file, not a pipe, so that
  # `outside` is still set after the loop.
  jq -r '.nodes[].instances[] | select(.action == "delete" and .reason == "delete_because_no_resource_config") | .address' \
    "$P/tfgraph.json" > "$P/unconfigured"
  while IFS= read -r addr; do
    [ -n "$addr" ] || continue
    # aws_vpc.main, module.net.aws_vpc.main["a"]: the block is `resource "aws_vpc" "main"`.
    bare=$(printf '%s' "$addr" | sed 's/\[[^]]*\]//g')
    name=${bare##*.}
    type=${bare%.*}
    type=${type##*.}
    # Where its block could have been: this stack's own directory, and the
    # shared modules for a resource inside a module. Never another stack's:
    # a same-named block there is another resource.
    case "$bare" in
      module.*) where="$(dir_of "$stack") infra/modules" ;;
      *) where=$(dir_of "$stack") ;;
    esac
    # shellcheck disable=SC2086 # `where` is one or two paths without spaces
    if ! git log --format=%H -E -G "^[[:space:]]*resource[[:space:]]+\"$type\"[[:space:]]+\"$name\"" \
      "${CI_SHA:-HEAD}" -- $where 2>/dev/null | grep -q .; then
      outside="$outside
- \`$addr\`"
    fi
  done < "$P/unconfigured"
  if [ -n "$outside" ]; then
    summary "### \`$stack\`: refused: the plan destroys what main never held
$outside

These are in the state and in no configuration, and no block of theirs was
ever in main's history: they were made outside this repository (an apply from
a laptop, another tool). Bring them into the code (an \`import\` block), or
remove them on purpose (a \`removed\` block, or a commit deleting their
block), and merge that."
    exit 4
  fi
fi

if [ "$mode" = deploy ]; then
  : "${TF_PLAN_KEY:?the deploy needs TF_PLAN_KEY, a secret of its environment}"
  encrypt "$P/tfplan" "$P/tfplan.enc"
  artifact_put tfplan.enc "$P/tfplan.enc"
fi
echo changes >&3
