#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
release_tag="$(git describe --tags --abbrev=0 HEAD)"
work_root="$(mktemp -d)"
release_root="${work_root}/release"
store_root="${work_root}/fixture"
compat_java_opts="${JAVA_OPTS:-} -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED"

cleanup() {
  rm -rf "${work_root}"
}
trap cleanup EXIT

echo "Writing compatibility fixture with Scriptum ${release_tag}"
git clone --quiet --depth 1 --branch "${release_tag}" \
  https://github.com/replikativ/scriptum.git "${release_root}"

clojure -T:build compile-java
(
  cd "${release_root}"
  clojure -T:build compile-java
)

fixture_path="${repo_root}/backward-compatibility-test/src"
old_deps="{:deps {org.replikativ/scriptum {:local/root \"${release_root}\"}} :paths [\"${fixture_path}\"]}"
current_deps="{:deps {org.replikativ/scriptum {:local/root \"${repo_root}\"}} :paths [\"${fixture_path}\"]}"

# Resolve each checkout as a library from an empty project. Otherwise the
# current project's direct dependencies also override the released writer.
cd "${work_root}"
BACK_COMPAT_ROOT="${store_root}" BACK_COMPAT_CACHE="release-cache" JAVA_OPTS="${compat_java_opts}" \
  clojure -Srepro -Sdeps "${old_deps}" -X backward-test/write
echo "Reading, mutating, and reopening ${release_tag} fixture with $(git -C "${repo_root}" rev-parse --short HEAD)"
BACK_COMPAT_ROOT="${store_root}" BACK_COMPAT_CACHE="current-cache" JAVA_OPTS="${compat_java_opts}" \
  clojure -Srepro -Sdeps "${current_deps}" -X backward-test/verify
