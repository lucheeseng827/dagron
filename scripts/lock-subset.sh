#!/bin/sh
# Fail unless every package a build resolved is one the committed lock has.
#
#   lock-subset.sh TESTED_LOCK BUILT_LOCK
#
# A package is (name, version, source, checksum): a same-version crate from
# another source (git rather than the registry) or with another checksum is a
# crate nothing in CI tested, as much as another version is. Path crates have
# no source or checksum line, and pruning a lock copies the entries it keeps
# unchanged, so a pruned lock passes.
#
# One script for both places that check this, so that they cannot drift:
# crates/dagron-api/Dockerfile runs it after the image's dependency build, and
# dagron-ee-build.yml's api-ee job runs it on pull requests against the same
# standalone crate layout, pruned the same way.
#
# POSIX sh (dash in the image, which has no pipefail), with awk, sort, comm and
# mktemp: each step's status is checked on its own.
set -eu

die() { echo "lock-subset: $*" >&2; exit 1; }

[ "$#" -eq 2 ] || die "usage: lock-subset.sh TESTED_LOCK BUILT_LOCK"
tested=$1
built=$2

tmp=$(mktemp -d) || die "mktemp failed"
trap 'rm -rf "$tmp"' EXIT

# `name version source checksum`, one a package; `-` for a field it has none of.
packages() {
  [ -r "$1" ] || die "cannot read $1"
  awk '
    function flush() { if (n != "") print n, (v == "" ? "-" : v), (s == "" ? "-" : s), (c == "" ? "-" : c); n = v = s = c = "" }
    /^\[/        { flush(); next }
    /^name = /     { n = $3 }
    /^version = /  { v = $3 }
    /^source = /   { s = $3 }
    /^checksum = / { c = $3 }
    END          { flush() }
  ' "$1" > "$tmp/raw" || die "could not parse $1"
  LC_ALL=C sort -u "$tmp/raw" > "$2" || die "could not sort the packages of $1"
}

packages "$tested" "$tmp/tested"
packages "$built" "$tmp/built"
[ -s "$tmp/tested" ] || die "$tested has no packages"
[ -s "$tmp/built" ] || die "$built has no packages: nothing to check"

LC_ALL=C comm -13 "$tmp/tested" "$tmp/built" > "$tmp/untested" || die "comm failed"
if [ -s "$tmp/untested" ]; then
  echo "lock-subset: $built resolved packages $tested does not have (name version source checksum):" >&2
  cat "$tmp/untested" >&2
  exit 1
fi
echo "lock-subset: all $(wc -l < "$tmp/built") packages of $built are in $tested"
