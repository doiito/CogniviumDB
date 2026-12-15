#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools cp find javac mkdir mktemp python3 rm sort xargs

if (( $# != 1 )) || [[ -z "$1" ]]; then
  echo 'usage: build-java-sdk-package.sh OUTPUT_DIRECTORY' >&2
  exit 2
fi

readonly repo_root="$(pwd -P)"
readonly requested_output="$1"
if [[ -e "${requested_output}" && ! -d "${requested_output}" ]]; then
  echo "Java SDK package output is not a directory: ${requested_output}" >&2
  exit 2
fi
mkdir -p -- "${requested_output}" target/client-sdk
readonly output="$(cd "${requested_output}" && pwd -P)"
if [[ -n "$(find "${output}" -mindepth 1 -print -quit)" ]]; then
  echo "Java SDK package output directory is not empty: ${output}" >&2
  exit 2
fi

workspace="$(mktemp -d target/client-sdk/java-package-build.XXXXXX)"
readonly workspace="${repo_root}/${workspace}"
cleanup() {
  rm -rf -- "${workspace}"
}
trap cleanup EXIT

readonly dependencies="${repo_root}/target/client-sdk/java-deps"
python3 ./scripts/prepare-java-sdk-deps.py "${dependencies}"
mkdir -p -- "${workspace}/classes"
find sdk/java/src/main/java -type f -name '*.java' -print0 \
  | sort -z \
  | xargs -0 javac --release 8 -encoding UTF-8 -Xlint:all -Werror \
      -cp "${dependencies}/*" -d "${workspace}/classes"

readonly jar="${output}/cogniviumdb-java-0.1.0.jar"
readonly pom="${output}/cogniviumdb-java-0.1.0.pom"
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-1700000000}" \
  python3 ./scripts/package-java-sdk.py "${workspace}/classes" sdk/java/pom.xml LICENSE "${jar}"
cp sdk/java/pom.xml "${pom}"
python3 ./scripts/check-java-sdk-package.py "${jar}" "${pom}"
echo 'JAVA SDK PACKAGE BUILD PASS: reproducible jar and publication POM'
