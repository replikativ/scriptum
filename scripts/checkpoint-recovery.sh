#!/usr/bin/env bash
# After compiling Java, run from the repository root. Linux and JDK 21+.
set -eu
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
worker() {
  nice -n 15 clojure -Srepro -J-Xmx1g -J-XX:ActiveProcessorCount=2 -J-XX:TieredStopAtLevel=1 -J--enable-native-access=ALL-UNNAMED -M:checkpoint-owner scripts/checkpoint_recovery.clj "$dir" "$1"
}
for step in seed resume reserve edit stream snapshot seal hold transfer release collect verify; do
  code=0
  worker "$step" || code=$?
  case "$step" in
    resume|verify) test "$code" = 0 ;;
    *) test "$code" = 137 && test -f "$dir/$step" || exit 1 ;;
  esac
done
echo "Checking that Scriptum 0.1.35 refuses to sweep the dedicated store"
(
  cd "$dir"
  nice -n 15 clojure -Srepro -J-Xmx1g -J-XX:ActiveProcessorCount=2 -J-XX:TieredStopAtLevel=1 \
    -Sdeps '{:deps {org.replikativ/scriptum {:mvn/version "0.1.35"}}}' -M -e '
    (require (quote [scriptum.konserve :as sk]) (quote [konserve.store :as ks]))
    (let [id #uuid "89aa4115-9dba-4daa-908f-c931586c2ead"
          store (ks/connect-store {:backend :file :path "index" :id id} {:sync? true})]
      (assert (= 3 sk/format-version))
      (assert (= 4 (try (sk/gc! store id) :unexpected
                        (catch clojure.lang.ExceptionInfo e (:store-version (ex-data e)))))))
    (shutdown-agents)'
)
