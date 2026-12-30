#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
backend=${1:-}
case "$backend" in
  lmdb|h2) ;;
  *) echo "Usage: bash run.sh {lmdb|h2}" >&2; exit 2 ;;
esac
dir=$(mktemp -d)
writer=
cleanup() {
  if [[ -n "$writer" ]]; then
    touch "$dir/halt"
    wait "$writer" || true
  fi
  rm -rf -- "$dir"
}
trap cleanup EXIT
clojure -Srepro -X:deps prep
clojure -Srepro -M:"$backend":probe "$backend" author "$dir" &
writer=$!
for ((i=0; i<1200; i++)); do
  if [[ -f "$dir/ready" ]]; then break; fi
  kill -0 "$writer" || { wait "$writer"; exit 1; }
  sleep 0.1
done
test -f "$dir/ready"
clojure -Srepro -M:"$backend":probe "$backend" contender "$dir"
status=0
wait "$writer" || status=$?
writer=
test "$status" = 17
clojure -Srepro -M:"$backend":probe "$backend" recover "$dir"
