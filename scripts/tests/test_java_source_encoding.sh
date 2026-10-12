#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools find javap locale mkdir mktemp rg rm sort xargs

readonly repo_root="$(pwd -P)"
mkdir -p "$repo_root/target/gate-tools"
fixture="$(mktemp -d "$repo_root/target/gate-tools/java-source-encoding.XXXXXXXX")"
case "$fixture" in
  "$repo_root"/target/gate-tools/java-source-encoding.*) ;;
  *) echo "unsafe Java encoding fixture path: $fixture" >&2; exit 1 ;;
esac
cleanup() {
  rm -rf -- "$fixture"
}
trap cleanup EXIT

rg -l --pcre2 '[^\x00-\x7F]' sdk/java/src/main/java sdk/java/src/test/java \
  > "$fixture/unicode-sources.txt"
test -s "$fixture/unicode-sources.txt"
test "$(LC_ALL=C locale charmap)" = ANSI_X3.4-1968

LC_ALL=C ./scripts/compile-java-sdk.sh "$fixture/classes"
find "$fixture/classes" -type f -name '*.class' -print0 \
  | sort -z \
  | xargs -0 javap -verbose > "$fixture/class-versions.txt"
readonly class_count="$(find "$fixture/classes" -type f -name '*.class' | wc -l)"
test "$class_count" -gt 0
test "$(rg -c 'major version: 52' "$fixture/class-versions.txt")" = "$class_count"

mkdir "$fixture/nonempty"
printf 'preserve\n' > "$fixture/nonempty/member"
if LC_ALL=C ./scripts/compile-java-sdk.sh "$fixture/nonempty" >/dev/null 2>&1; then
  echo 'Java SDK compiler accepted a nonempty output directory' >&2
  exit 1
fi
test "$(< "$fixture/nonempty/member")" = preserve

test "$(rg -F -c './scripts/compile-java-sdk.sh "${java_classes}"' scripts/check-client-sdk.sh)" = 1
test "$(rg -F -c 'stage java-build ./scripts/compile-java-sdk.sh "$evidence/classes"' scripts/test-retention-control-clients.sh)" = 1
if rg -n 'xargs .*javac|xargs -0 javac' scripts/check-client-sdk.sh scripts/test-retention-control-clients.sh; then
  echo 'a Java SDK consumer still owns javac arguments' >&2
  exit 1
fi

echo 'JAVA SOURCE ENCODING TEST PASS: C locale compiles UTF-8 sources to Java 8 classfiles'
