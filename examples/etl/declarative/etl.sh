#!/usr/bin/env bash
# Save the declarative-ETL examples to dagron-api, and run one of them.
#
#   ./etl.sh load          save (or update) etl-library, then pipelines/*.yaml;
#                          LIBRARY=libraries/<flavour>.yaml saves that flavour
#                          as etl-library instead (s3-compatible, workload-identity)
#   ./etl.sh save FILE     save (or update) one workflow file, such as one of
#                          migrate/*.yaml
#   ./etl.sh run NAME [KEY=VALUE ...]
#                          run a saved pipeline (orders-clean, …), its parameters
#                          overridden (input=s3://…), and wait for it
#   ./etl.sh schedule NAME CRON
#                          run it on a schedule, e.g. "0 30 2 * * *" (02:30 daily);
#                          each fire passes its UTC date as the `ds` parameter
#
# Environment: API (http://localhost:8080), EMAIL and PASSWORD (the quickstart's
# seeded admin), STEP_CSV_IMAGE (the image etl-library pins; the published one
# unless set). Needs curl and jq. `make etl-quickstart` runs `load` for you.
set -euo pipefail
cd "$(dirname "$0")"

API=${API:-http://localhost:8080}
# API's origin (scheme://host[:port], any path or trailing slash left off),
# sent as Origin with each write: dagron-api takes a write made with the
# session cookie only from its own origin (CSRF).
api_rest="${API#*://}"
API_ORIGIN="${API%%://*}://${api_rest%%/*}"
EMAIL=${EMAIL:-admin@local}
PASSWORD=${PASSWORD:-dagron-admin}
IMAGE=${STEP_CSV_IMAGE:-mancube/dagron-step-csv:0.13}
LIBRARY=${LIBRARY:-etl-library.yaml}

jar=$(mktemp)
resp=$(mktemp)
trap 'rm -f "$jar" "$resp"' EXIT

wait_for_api() {
  for _ in $(seq 1 60); do
    curl -fsS -o /dev/null "$API/readyz" 2>/dev/null && return 0
    sleep 2
  done
  echo "dagron-api at $API is not ready after 2 minutes; see: make logs" >&2
  exit 1
}

login() {
  curl -fsS -c "$jar" -o /dev/null -X POST "$API/api/login" -H 'Content-Type: application/json' \
    -d "$(jq -n --arg e "$EMAIL" --arg p "$PASSWORD" '{email: $e, password: $p}')"
}

id_of() {
  curl -fsS -b "$jar" "$API/api/workflows" |
    jq -r --arg n "$1" '(if type == "array" then . else (.items // .workflows // []) end)[] | select(.name == $n) | .id' |
    head -n 1
}

# Save a workflow file, or update it if one of that name is already saved.
save() {
  local file=$1 spec name body code id
  spec=$(sed "s|mancube/dagron-step-csv:0.13|$IMAGE|" "$file")
  # The name as YAML reads it: its quotes, a trailing comment and spaces off.
  name=$(sed -n 's/^name:[[:space:]]*//p' "$file" | head -n 1 \
    | sed -e 's/[[:space:]]#.*$//' -e 's/[[:space:]]*$//' -e "s/^\"\(.*\)\"\$/\1/" -e "s/^'\(.*\)'\$/\1/")
  body=$(jq -n --arg spec "$spec" '{spec: $spec}')
  code=$(curl -sS -o "$resp" -w '%{http_code}' -b "$jar" -H "Origin: $API_ORIGIN" -X POST "$API/api/workflows" \
    -H 'Content-Type: application/json' -d "$body")
  case $code in
    200|201) echo "saved    $name" ;;
    409)
      id=$(id_of "$name")
      curl -fsS -o /dev/null -b "$jar" -H "Origin: $API_ORIGIN" -X PUT "$API/api/workflows/$id" -H 'Content-Type: application/json' -d "$body"
      echo "updated  $name"
      ;;
    *) echo "$file: $code $(cat "$resp")" >&2; exit 1 ;;
  esac
}

case ${1:-} in
  load)
    wait_for_api
    login
    save "$LIBRARY"                # first: the pipelines' `use:` is checked on save
    for p in pipelines/*.yaml; do save "$p"; done
    ;;
  save)
    file=${2:?usage: ./etl.sh save FILE}
    wait_for_api
    login
    save "$file"
    ;;
  run)
    name=${2:?usage: ./etl.sh run NAME [KEY=VALUE ...]}
    shift 2
    params='{}'
    for kv in "$@"; do
      params=$(jq -c --arg k "${kv%%=*}" --arg v "${kv#*=}" '. + {($k): $v}' <<<"$params")
    done
    wait_for_api
    login
    id=$(id_of "$name")
    [ -n "$id" ] || { echo "no saved workflow named $name; run ./etl.sh load first" >&2; exit 1; }
    run=$(curl -fsS -b "$jar" -H "Origin: $API_ORIGIN" -X POST "$API/api/workflows/$id/run" -H 'Content-Type: application/json' \
      -d "$(jq -n --argjson p "$params" '{parameters: $p}')" | jq -r '.run_id // .id')
    echo "run      $run ($name)"
    curl -fsS -b "$jar" "$API/api/runs/$run/wait?timeout_secs=300" | jq -r '"status   \(.status)"'
    curl -fsS -b "$jar" "$API/api/runs/$run" |
      jq -r '(.tasks // [])[] | "task     \(.name): \(.status)  \(.output // "" | gsub("\n"; ""))"'
    ;;
  schedule)
    name=${2:?usage: ./etl.sh schedule NAME CRON}
    cron=${3:?usage: ./etl.sh schedule NAME CRON}
    wait_for_api
    login
    id=$(id_of "$name")
    [ -n "$id" ] || { echo "no saved workflow named $name; run ./etl.sh load first" >&2; exit 1; }
    code=$(curl -sS -o "$resp" -w '%{http_code}' -b "$jar" -H "Origin: $API_ORIGIN" -X POST "$API/api/schedules" -H 'Content-Type: application/json' \
      -d "$(jq -n --arg w "$id" --arg c "$cron" '{workflow_id: $w, cron_expr: $c}')")
    case $code in
      200|201) echo "scheduled $name: $cron" ;;
      *) echo "$name: $code $(cat "$resp")" >&2; exit 1 ;;
    esac
    ;;
  *)
    sed -n '2,18p' "$0"
    exit 2
    ;;
esac
