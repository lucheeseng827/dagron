#!/usr/bin/env bash
# shop_daily in the compose stack, on a schedule: the Phase 6 check where it
# runs. dagron (engine and dagron-api, built from this checkout) on the Docker
# executor, MinIO for the lake, the shop's Postgres and its reviews API as
# services (compose.etl.yaml, profiles s3 and shop), each step task in its
# step's image. e2e.sh is the same check on one machine, without the stack.
#
#   1. shop_daily is saved and scheduled (every 15 s); a fire runs it for its
#      day (the UTC date), extract → clean → Parquet in s3://etl, and the
#      schedule is removed once a fired run has succeeded.
#   2. that day run again, by hand, writes the same objects, byte for byte.
#   3. 2026-11-17 (the day shop.sql and reviews_api.py hold) run twice writes
#      the same objects both times, and they are not empty: the orders and
#      reviews landed raw, cleaned, as Parquet.
#
# From the module root: examples/etl/declarative/extract/compose-e2e.sh
#   PREBUILT=1   use images already built: <project>-engine,
#                <project>-dagron-api, and STEP_SQL_IMAGE, STEP_HTTP_IMAGE,
#                STEP_CSV_IMAGE (dagron-step-{sql,http,csv}:local); else they
#                are built here from their Dockerfiles
#   PROJECT      the compose project (dagron-shop)
#   KEEP=1       leave the stack up
#
# Needs docker with compose, curl and jq. Takes the host's 8080 (dagron-api)
# and 9000 (MinIO), and the docker network `dagron-etl` (compose.etl.yaml's):
# stop a laptop ETL stack first.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
etl=$(cd "$here/.." && pwd)
module=$(cd "$here/../../../.." && pwd)
project=${PROJECT:-dagron-shop}
export ETL_DATA=$etl
export STEP_SQL_IMAGE=${STEP_SQL_IMAGE:-dagron-step-sql:local}
export STEP_HTTP_IMAGE=${STEP_HTTP_IMAGE:-dagron-step-http:local}
export STEP_CSV_IMAGE=${STEP_CSV_IMAGE:-dagron-step-csv:local}
export API=${API:-http://localhost:8080}
compose=(docker compose -p "$project" -f "$module/compose.yaml" -f "$module/compose.etl.yaml" --profile s3 --profile shop)
# Long-running, waited for; minio-seed runs once and exits.
services=(postgres engine dagron-api minio shop-db reviews-api)
jar=$(mktemp)
logs() {
  for s in engine dagron-api shop-db reviews-api minio; do
    echo "::group::$s"
    "${compose[@]}" logs --tail 80 "$s" 2>&1 || true
    echo "::endgroup::"
  done
}
cleanup() {
  status=$?
  [ "$status" = 0 ] || logs
  rm -f "$jar"
  if [ "${KEEP:-}" = 1 ]; then
    echo "kept the stack: ${compose[*]} down -v"
  else
    "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

if [ -z "${PREBUILT:-}" ]; then
  echo "== building the step images and the stack from this checkout"
  docker build -q -t "$STEP_SQL_IMAGE" -f "$module/crates/dagron-step-sql/Dockerfile" "$module" >/dev/null
  docker build -q -t "$STEP_HTTP_IMAGE" -f "$module/crates/dagron-step-http/Dockerfile" "$module" >/dev/null
  docker build -q -t "$STEP_CSV_IMAGE" -f "$module/crates/dagron-step-csv/Dockerfile" "$module" >/dev/null
  "${compose[@]}" build engine dagron-api
fi

for port in 8080 9000; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$port/"; then
    fail "something already answers on :$port (a laptop ETL stack?): stop it first"
  fi
done

echo "== starting the stack (engine on the Docker executor, MinIO, the shop)"
"${compose[@]}" up -d --no-build --wait "${services[@]}" 2>&1 | tail -3
# The bucket, made once MinIO answers: waited for, its failure the run's.
"${compose[@]}" run --rm --no-deps minio-seed >/dev/null || fail "seeding MinIO's etl bucket failed"

# The API, signed in as the stack's seeded admin. Origin goes with every
# call, reads too: dagron-api takes a write made with the session cookie only
# from its own origin (CSRF), and a read ignores it.
api() {
  local method=$1 path=$2 body=${3:-}
  curl -fsS -b "$jar" -H "Origin: $API" -X "$method" "$API$path" -H 'Content-Type: application/json' ${body:+-d "$body"}
}
for _ in $(seq 1 90); do
  curl -fsS -o /dev/null "$API/readyz" 2>/dev/null && break
  sleep 2
done
curl -fsS -c "$jar" -o /dev/null -X POST "$API/api/login" -H 'Content-Type: application/json' \
  -d '{"email":"admin@local","password":"dagron-admin"}' || fail "cannot sign in to $API"

# Every object of one day in the lake, with its sha256 and size: read inside
# MinIO. Each object is read whole before its line is printed, its digest and
# size both from what was read, so a failed read fails this, not a line for no
# bytes.
objects() {
  "${compose[@]}" exec -T -e DAY="$1" minio sh -c '
    mc alias set l http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null || exit 1
    mc find l/etl --path "*ds=$DAY/*" | sort | while read -r o; do
      mc cat "$o" >/tmp/object || exit 1
      printf "%s %s %s\n" "$(sha256sum </tmp/object | cut -d" " -f1)" "$(wc -c </tmp/object | tr -d " ")" "$o"
    done
    status=$?
    rm -f /tmp/object
    exit "$status"'
}

# Wait for no run of the workflow to be in flight.
settle() {
  for _ in $(seq 1 90); do
    busy=$(api GET "/api/workflows/$1/runs?limit=50" |
      jq '[(if type == "array" then . else (.runs // .items // []) end)[] | select(.status | IN("succeeded", "failed", "cancelled", "skipped") | not)] | length')
    [ "$busy" = 0 ] && return 0
    sleep 2
  done
  fail "runs of the workflow still in flight after 3 minutes"
}

# A run's end: its status, `unknown` where the wait itself failed, so the
# failing tasks are listed either way.
wait_run() {
  api GET "/api/runs/$1/wait?timeout_secs=600" 2>/dev/null | jq -r '.status // "unknown"' || echo unknown
}

# The last run run_day made, for its tasks' counts.
last_run=
run_day() {
  local id=$1 day=$2 run status
  run=$(api POST "/api/workflows/$id/run" "$(jq -n --arg d "$day" '{parameters: {ds: $d}}')" | jq -r '.run_id // .id')
  status=$(wait_run "$run")
  [ "$status" = succeeded ] || {
    api GET "/api/runs/$run" | jq -r '(.tasks // [])[] | "  \(.name): \(.status)  \(.output // "" | gsub("\n"; " "))"' >&2
    fail "the run of $day: $status"
  }
  echo "  run $run ($day): $status"
  last_run=$run
}

echo "== 1. shop_daily saved and scheduled; a fire extracts and cleans its day"
"$etl/etl.sh" save extract/shop_daily.yaml
id=$(api GET /api/workflows | jq -r '(if type == "array" then . else (.items // .workflows // []) end)[] | select(.name == "shop_daily") | .id' | head -n 1)
[ -n "$id" ] || fail "shop_daily was not saved"
# The runs of shop_daily already there (a stack kept with KEEP=1 has some):
# a fired run is one not among them.
seen=$(api GET "/api/workflows/$id/runs?limit=50" | jq -c '[(if type == "array" then . else (.runs // .items // []) end)[] | .id]')
schedule=$(api POST /api/schedules "$(jq -n --arg w "$id" '{workflow_id: $w, cron_expr: "*/15 * * * * *"}')" | jq -r .id)
[ -n "$schedule" ] && [ "$schedule" != null ] || fail "the schedule was not made"
# The first fire's run; the schedule removed at once, so no other piles up
# behind it (any that did write the same day's same objects).
fired=
for _ in $(seq 1 90); do
  fired=$(api GET "/api/workflows/$id/runs?limit=50" |
    jq -r --argjson seen "$seen" '[(if type == "array" then . else (.runs // .items // []) end)[] | select((.trigger_kind // "") | test("sched"; "i")) | select(.id | IN($seen[]) | not)] | first | .id // empty')
  [ -n "$fired" ] && break
  sleep 2
done
api DELETE "/api/schedules/$schedule" >/dev/null
[ -n "$fired" ] || fail "the schedule did not fire in 3 minutes"
status=$(wait_run "$fired")
[ "$status" = succeeded ] || {
  api GET "/api/runs/$fired" | jq -r '(.tasks // [])[] | "  \(.name): \(.status)  \(.output // "" | gsub("\n"; " "))"' >&2
  fail "the scheduled run: $status"
}
echo "  run $fired (scheduled): $status"
settle "$id"
# The day the fire was for: the UTC date of its fire time, which the engine
# records as the run's trigger event and takes its `ds` from. Not the clock's
# date here, which a fire across midnight would leave behind.
event=$(api GET "/api/runs/$fired" | jq -r '.trigger.event_id // empty')
[ -n "$event" ] || fail "the scheduled run $fired has no fire time"
day=$(date -u -d "$event" +%F)
before=$(objects "$day")
[ "$(grep -c . <<<"$before")" -ge 4 ] || { echo "$before"; fail "the scheduled run of $day did not land its objects"; }
echo "$before" | sed 's/^/  /'

echo "== 2. $day run again by hand writes the same objects"
run_day "$id" "$day"
after=$(objects "$day")
[ "$before" = "$after" ] || { diff <(echo "$before") <(echo "$after") || true; fail "the re-run of $day wrote other objects"; }

echo "== 3. 2026-11-17 run twice: the same objects, and not empty"
run_day "$id" 2026-11-17
first=$(objects 2026-11-17)
run_day "$id" 2026-11-17
second=$(objects 2026-11-17)
echo "$first" | sed 's/^/  /'
[ "$first" = "$second" ] || { diff <(echo "$first") <(echo "$second") || true; fail "the re-run of 2026-11-17 wrote other objects"; }
for want in raw/shop/orders/ds=2026-11-17/orders.parquet raw/shop/reviews/ds=2026-11-17/reviews.ndjson \
  clean/shop/orders/ds=2026-11-17/orders.parquet clean/shop/reviews/ds=2026-11-17/reviews.parquet; do
  size=$(awk -v w="$want" 'index($3, w) { print $2 }' <<<"$first")
  [ "${size:-0}" -gt 0 ] || fail "$want is missing or empty"
done
# And rows in them, not just bytes: a Parquet file with no rows still has its
# metadata. The counts are the steps' own (each prints its last line as JSON):
# the five reviews the API serves for the day, the five order rows shop.sql
# has for it read back from the raw Parquet, and the clean steps keeping some.
api GET "/api/runs/$last_run" | jq -e '
  def stats($t): [.tasks[] | select(.name == $t) | (.output // "") | split("\n")[] | select(startswith("{")) | fromjson?] | last;
  stats("extract_reviews").records == 5
  and stats("clean_orders").rows_in == 5 and stats("clean_orders").rows_out > 0
  and stats("clean_reviews").rows_in == 5 and stats("clean_reviews").rows_out > 0' >/dev/null || {
  api GET "/api/runs/$last_run" | jq -r '.tasks[] | "  \(.name): \((.output // "") | split("\n") | map(select(startswith("{"))) | last // "no JSON line")"' >&2
  fail "the 2026-11-17 run did not land the day's rows"
}

echo "OK: shop_daily in the compose stack, on a schedule, a re-run of a day writing the same objects"
