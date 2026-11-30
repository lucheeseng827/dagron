#!/usr/bin/env bash
# shop_daily on this machine, end to end: dagron's local executor runs the
# workflow twice against a Postgres and the stub reviews API (reviews_api.py),
# with a directory standing in for the lake (file://, through the same object
# store code as s3://), and every object the two runs wrote is compared byte
# for byte. The Phase 6 check: one day extracted from a database and from a
# paginated API, landed raw, cleaned, landed as Parquet, and a re-run of the
# same day writing identical objects.
#
#   PG_URL=postgres://etl:etl@127.0.0.1:5432/shop examples/etl/declarative/extract/e2e.sh
#
# Needs cargo, psql and python3 with PyYAML. Seeds PG_URL's database with
# shop.sql, which drops and recreates a table `orders` there: point it at a
# database of its own.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
module=$(cd "$here/../../../.." && pwd)
: "${PG_URL:?set PG_URL to a Postgres database this may write: postgres://user:password@host:port/db}"
port=${REVIEWS_PORT:-8765}
work=$(mktemp -d "${TMPDIR:-/tmp}/shop-daily-e2e.XXXXXX")
api=
trap '[ -n "$api" ] && kill "$api" 2>/dev/null; true' EXIT

echo "== building dagron and the three steps"
(
  cd "$module"
  cargo build -q -p dagron --bin dagron
  cargo build -q -p dagron-step-sql --features export
  cargo build -q -p dagron-step-http --features object-store,compression
  cargo build -q -p dagron-step-csv --features object-store,parquet,compression
)
# The local executor runs a task's command as it is written, so the steps are
# found on PATH, as they are in their images.
export PATH="$module/target/debug:$PATH"

echo "== seeding the shop's orders, starting the reviews API on :$port"
psql -q -v ON_ERROR_STOP=1 "$PG_URL" -f "$here/shop.sql"
REVIEWS_API_TOKEN=e2e-token python3 "$here/reviews_api.py" "$port" 127.0.0.1 &
api=$!
python3 - "$port" <<'EOF'
import socket, sys, time
for _ in range(100):
    try:
        socket.create_connection(("127.0.0.1", int(sys.argv[1])), 0.2).close()
        sys.exit(0)
    except OSError:
        time.sleep(0.1)
sys.exit("the reviews API did not start")
EOF

# The DSN without its password: the password goes in as a secret, as a task's
# would. NUL-separated, so a password keeps its spaces; an empty authority (a
# local socket, postgresql:///shop) stays empty.
{ IFS= read -r -d '' dsn; IFS= read -r -d '' password; } < <(python3 - "$PG_URL" <<'EOF'
import sys
from urllib.parse import urlsplit, unquote

def split(url):
    """The URL without its password, and the password: from its userinfo, or
    from a `password=` in its query, which libpq reads too. Rebuilt by hand:
    urlunsplit writes postgresql:///shop back as postgresql:/shop."""
    u = urlsplit(url)
    userinfo, at, hostport = u.netloc.rpartition("@")
    netloc = f"{userinfo.split(':', 1)[0]}@{hostport}" if at else u.netloc
    password = unquote(u.password or "")
    kept = []
    for pair in u.query.split("&") if u.query else []:
        key, _, value = pair.partition("=")
        if unquote(key) == "password":
            password = unquote(value)
        else:
            kept.append(pair)
    query = "&".join(kept)
    dsn = f"{u.scheme}://{netloc}{u.path}" + (f"?{query}" if query else "")
    return dsn, password

# The cases this has to get right, checked on every run.
for url, want in [
    ("postgres://etl:etl@127.0.0.1:5432/shop", ("postgres://etl@127.0.0.1:5432/shop", "etl")),
    ("postgresql:///shop", ("postgresql:///shop", "")),
    ("postgresql://etl@/shop?host=/var/run/postgresql", ("postgresql://etl@/shop?host=/var/run/postgresql", "")),
    ("postgres://etl:%20sp%40ce%20@db:5432/shop", ("postgres://etl@db:5432/shop", " sp@ce ")),
    ("postgresql:///shop?host=/var/run/postgresql&password=s%20cr%26t&user=etl",
     ("postgresql:///shop?host=/var/run/postgresql&user=etl", "s cr&t")),
]:
    assert split(url) == want, (url, split(url), want)

dsn, password = split(sys.argv[1])
sys.stdout.write(dsn + "\0" + password + "\0")
EOF
)

# Runs 1 and 2 are the same day; run 3 a day with no orders and no reviews,
# which lands empty files and succeeds.
for run in 1 2 3; do
  day=2026-11-17
  [ "$run" = 3 ] && day=2026-11-10
  echo "== run $run (ds=$day)"
  python3 - "$here/shop_daily.yaml" "$work/run$run.yaml" "file://$work/lake$run" "$dsn" "http://127.0.0.1:$port/v1/reviews" "$day" <<'EOF'
import sys, yaml
src, dst, lake, dsn, api, day = sys.argv[1:]
wf = yaml.safe_load(open(src))
wf["parameters"].update(lake=lake, shop_dsn=dsn, reviews_api=api, ds=day)
# Where the credentials go is pinned (`enum`), so a run cannot move it: this
# is an edit of the workflow, for this machine, and pins this machine's.
for k, v in dict(lake=lake, shop_dsn=dsn, reviews_api=api).items():
    wf["param_schema"][k]["enum"] = [v]
open(dst, "w").write(yaml.safe_dump(wf, sort_keys=False))
EOF
  (
    cd "$work"
    DAGRON_SECRET_SHOP_DB_PASSWORD="$password" DAGRON_SECRET_REVIEWS_API_TOKEN=e2e-token \
    DAGRON_SECRET_S3_ACCESS_KEY_ID=unused DAGRON_SECRET_S3_SECRET_ACCESS_KEY=unused LOG_LEVEL=error \
      dagron "run$run.yaml" "$work/run$run.db" >"run$run.log" 2>&1
  ) || { cat "$work/run$run.log"; exit 1; }
  python3 - "$work/run$run.db" <<'EOF'
import sqlite3, sys
c = sqlite3.connect(sys.argv[1])
(run,) = c.execute("SELECT status FROM workflow_runs").fetchone()
tasks = c.execute("SELECT name, status, coalesce(output, '') FROM task_runs ORDER BY name").fetchall()
for name, status, out in tasks:
    last = [l for l in out.splitlines() if l.startswith("{")][-1:] or [""]
    print(f"   {name:16} {status:10} {last[0][:110]}")
if run != "succeeded" or any(s != "succeeded" for _, s, _ in tasks):
    for name, status, out in tasks:
        if status != "succeeded":
            print(f"\n--- {name}\n{out}")
    sys.exit(f"run: {run}")
EOF
done

echo "== the objects each run wrote"
(cd "$work/lake1" && find . -type f | sort) >"$work/objects1"
(cd "$work/lake2" && find . -type f | sort) >"$work/objects2"
diff "$work/objects1" "$work/objects2"
while read -r f; do
  cmp -s "$work/lake1/$f" "$work/lake2/$f" || { echo "differs between the runs: $f"; exit 1; }
  printf '   %-60s %6s bytes, the same in both runs\n' "$f" "$(wc -c <"$work/lake1/$f")"
done <"$work/objects1"
test "$(wc -l <"$work/objects1")" -ge 4 || { echo "fewer objects than the four the workflow lands"; exit 1; }
for f in raw/shop/orders/ds=2026-11-10/orders.parquet raw/shop/reviews/ds=2026-11-10/reviews.ndjson \
         clean/shop/orders/ds=2026-11-10/orders.parquet clean/shop/reviews/ds=2026-11-10/reviews.parquet; do
  test -f "$work/lake3/$f" || { echo "the empty day did not land $f"; exit 1; }
done
# And empty, not just there: no line in the raw JSON lines; the raw Parquet read
# as no rows by the clean step (its rows_in), and the clean Parquet written with
# none (its rows_out). A Parquet file with no rows still has its metadata, so
# its size says nothing.
test ! -s "$work/lake3/raw/shop/reviews/ds=2026-11-10/reviews.ndjson" || { echo "the empty day's reviews have records"; exit 1; }
python3 - "$work/run3.db" <<'EOF'
import json, sqlite3, sys
c = sqlite3.connect(sys.argv[1])
def last(task):
    (out,) = c.execute("SELECT output FROM task_runs WHERE name = ?", (task,)).fetchone()
    return json.loads([l for l in out.splitlines() if l.startswith("{")][-1])
assert last("extract_reviews")["records"] == 0, last("extract_reviews")
for task in ("clean_orders", "clean_reviews"):
    stats = last(task)
    assert stats["rows_in"] == 0 and stats["rows_out"] == 0, (task, stats)
EOF
echo "   a day with no orders and no reviews landed its four files, with no rows"
echo "ok: extracted, landed raw, cleaned, landed as Parquet; a re-run of the day wrote identical objects ($work)"
