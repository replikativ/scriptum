#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
backend=${1:-file}
case "$backend" in
  file) profile=:worlds ;;
  lmdb|h2) profile=":$backend:worlds" ;;
  *) echo "Usage: bash worlds.sh {file|lmdb|h2}" >&2; exit 2 ;;
esac
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
mkdir "$dir/trial"
clojure -Srepro -X:deps prep
for phase in author handoff recover; do
  status=0
  clojure -Srepro -M"$profile" "$backend" "$phase" "$dir" || status=$?
  case "$phase:$status" in
    author:17|handoff:18|recover:0) ;;
    *) echo "Unexpected $phase status $status" >&2; exit 1 ;;
  esac
done
