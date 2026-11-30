# infra/ci/lib.sh: what plan.sh and apply.sh share. Sourced, never run.

# OpenTofu, or `TF=terraform`: the scripts use only what the two share.
TF=${TF:-tofu}

# How long a plan or an apply waits for a state lock someone else holds (a
# peer's apply, another tool) before it fails and says who holds it.
LOCK_TIMEOUT=${TF_LOCK_TIMEOUT:-10m}

dir_of() { printf 'infra/stacks/%s' "$1"; }

# A demo's local states, in a directory every job sees. A remote backend
# (s3, gcs, azurerm, …) needs none of this: leave TF_STATE_DIR unset.
if [ -n "${TF_STATE_DIR:-}" ]; then
  export TF_VAR_state_dir="$TF_STATE_DIR"
fi

tf_init() {
  if [ -n "${TF_STATE_DIR:-}" ]; then
    "$TF" -chdir="$(dir_of "$1")" init -input=false -no-color -lock-timeout="$LOCK_TIMEOUT" \
      -backend-config="path=$TF_STATE_DIR/$1.tfstate" >&2
  else
    "$TF" -chdir="$(dir_of "$1")" init -input=false -no-color -lock-timeout="$LOCK_TIMEOUT" >&2
  fi
}

# OUT ERR ARGS...: terraform ARGS, its stdout to OUT and stderr to ERR, and
# waits for it; sets TF_RC to how it ended. A plan or an apply holds the
# state's lock, so a cancel must let it stop, not kill it:
#
# - A cancelled job's steps are sent SIGTERM once, to their whole process
#   group (dagron-ci-exec), then SIGKILL once `stop_grace_secs` is over.
# - terraform is in that group, so it hears the cancel once: it finishes what
#   it is doing to a resource, writes the state, releases the lock, exits.
#   (Told twice, it exits at once, holding the lock: nothing here passes the
#   signal on again.)
# - This script, which also hears it, ignores it and waits for terraform, so
#   that its EXIT trap does not remove the plan terraform is applying.
# - A SIGKILL takes terraform down with the rest, and its lock stays held:
#   the next plan says so, and terraform-unlock releases it.
tf_run() {
  out=$1
  err=$2
  shift 2
  "$TF" "$@" > "$out" 2> "$err" &
  tf_pid=$!
  trap '' TERM INT
  wait "$tf_pid"
  TF_RC=$?
  # Not back to the default: a signal's default death skips the EXIT trap,
  # which removes the decrypted plan. Exiting runs it.
  trap 'exit 143' TERM INT
}

# STACK [PATH...]: did anything this stack is built from change in this
# pull request? Its own directory, the shared modules, these scripts, and the
# paths given (a stack whose outputs it reads). Where it cannot tell (no base
# commit, or its history was not fetched), it says yes: a plan too many is
# safe, a plan skipped is not.
changed() {
  stack=$1
  shift
  base=${CI_BASE_SHA:-}
  case "$base" in "" | 0000000000000000000000000000000000000000) return 0 ;; esac
  git cat-file -e "$base^{commit}" 2>/dev/null || return 0
  ! git diff --quiet "$base" "${CI_SHA:-HEAD}" -- "$(dir_of "$stack")" infra/modules infra/ci "$@"
}

# Markdown for the job's check run (CI_STEP_SUMMARY), else the log. As is:
# it carries text others set (a lock's holder, resource addresses), so no
# escape in it is interpreted.
summary() {
  printf '%s\n' "$1" >> "${CI_STEP_SUMMARY:-/dev/stderr}"
}

# STACK TFGRAPH: what the plan does, for the pull request's check. Addresses,
# actions and counts: what the graph holds that is not a value.
summary_of() {
  jq -r --arg s "$1" '
    def glyph: {"create": "+", "update": "~", "replace": "±", "delete": "−", "import": "←",
                "move": "→", "read": "≡", "forget": "⊘", "mixed": "*"}[.] // "?";
    "### `\($s)`: " + ([.summary | to_entries[] | select(.key != "no-op") | "\(.value) to \(.key)"] | join(", ")),
    "",
    "| | Resource | Instances |",
    "|---|---|---|",
    (.nodes[] | "| \(.action | glyph) | `\(.id)` | \([.instances[] | select(.action != "no-op")] | length) |"),
    "",
    (if ((.outputs // []) | length) > 0 then "Outputs changed: " + ([.outputs[] | "`\(.name)`"] | join(", ")) + "\n" else empty end),
    "Each resource'"'"'s change, attribute by attribute with values masked, is in the run: open this job'"'"'s plan graph."
  ' "$2" >> "${CI_STEP_SUMMARY:-/dev/stderr}"
}

# NAME FILE: keep FILE as this job's artifact NAME. Through dagron-api's task
# artifact API in a container (artifact_api: true), else the run's artifact
# directory (`dagron-ci run --executor local`).
artifact_put() {
  if [ -n "${DAGRON_ARTIFACTS_API:-}" ]; then
    printf 'Authorization: Bearer %s\n' "$DAGRON_ARTIFACTS_TOKEN" |
      curl -fsS -H @- -T "$2" "$DAGRON_ARTIFACTS_API/$DAGRON_TASK/$1"
  elif [ -n "${DAGRON_ARTIFACTS:-}" ]; then
    mkdir -p "$DAGRON_ARTIFACTS/$DAGRON_TASK"
    cp "$2" "$DAGRON_ARTIFACTS/$DAGRON_TASK/$1"
  else
    echo "no artifact store: $1 is kept nowhere" >&2
  fi
}

# JOB/NAME FILE: fetch another job's artifact of this run.
artifact_get() {
  if [ -n "${DAGRON_ARTIFACTS_API:-}" ]; then
    printf 'Authorization: Bearer %s\n' "$DAGRON_ARTIFACTS_TOKEN" |
      curl -fsS -H @- -o "$2" "$DAGRON_ARTIFACTS_API/$1"
  elif [ -n "${DAGRON_ARTIFACTS:-}" ]; then
    cp "$DAGRON_ARTIFACTS/$1" "$2"
  else
    echo "no artifact store to read $1 from" >&2
    return 1
  fi
}

# STACK ERRFILE: a failure terraform said was the state lock. Says who holds
# it (terraform's Lock Info: an id, who, the operation and when; no values),
# and exits 75 (EX_TEMPFAIL): try again once they are done.
lock_failure() {
  grep -q "Error acquiring the state lock" "$2" || return 0
  info=$(grep -E "^ *(ID|Path|Operation|Who|Created):" "$2" | sed 's/^ */- /')
  summary "### \`$1\`: blocked by a state lock

Someone else holds the state's lock, and it was not released within $LOCK_TIMEOUT:

$info

Nothing was planned or applied. When they are done, run the pipeline again
(re-run its failed jobs). If nobody holds it (a job that was killed while
applying), **Request unlock** on this run's page in dagron (or run the
\`terraform-unlock\` pipeline): an approver confirms, and it is released."
  # The same, for the console's "Request unlock": who holds which lock, and
  # the pipeline that releases it. Names and times only, as terraform said them.
  lock=$(mktemp)
  jq -n --arg stack "$1"     --arg id "$(sed -n 's/^ *ID: *//p' "$2" | head -1)"     --arg who "$(sed -n 's/^ *Who: *//p' "$2" | head -1)"     --arg operation "$(sed -n 's/^ *Operation: *//p' "$2" | head -1)"     --arg created "$(sed -n 's/^ *Created: *//p' "$2" | head -1)"     '{format: "dagron.tflock.v1", stack: $stack, id: $id, who: $who, operation: $operation,
      created: $created, unlock_pipeline: "terraform-unlock"}' > "$lock"
  artifact_put lock.json "$lock" || echo "the lock's details were not kept" >&2
  rm -f "$lock"
  exit 75
}

# The saved plan holds every value in the clear: it crosses from the plan job
# to the apply job encrypted, with a key only this environment's runs are
# given (TF_PLAN_KEY, a secret of the environment). The approval pins the
# ciphertext's digest, so it cannot be swapped either.
encrypt() { openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -pass env:TF_PLAN_KEY -in "$1" -out "$2"; }
decrypt() { openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -pass env:TF_PLAN_KEY -in "$1" -out "$2"; }
