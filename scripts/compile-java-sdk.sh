#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools find javac mkdir sort xargs

if (( $# != 1 )) || [[ -z "$1" ]]; then
  echo 'usage: compile-java-sdk.sh OUTPUT_DIRECTORY' >&2
  exit 2
fi

readonly java_classes="$1"
if [[ -e "$java_classes" && ! -d "$java_classes" ]]; then
  echo "Java SDK output is not a directory: $java_classes" >&2
  exit 2
fi
mkdir -p -- "$java_classes"
if [[ -n "$(find "$java_classes" -mindepth 1 -print -quit)" ]]; then
  echo "Java SDK output directory is not empty: $java_classes" >&2
  exit 2
fi

find sdk/java/src/main/java sdk/java/src/test/java -type f -name '*.java' -print0 \
  | sort -z \
  | xargs -0 javac --release 8 -encoding UTF-8 -Xlint:all -Werror -d "$java_classes"

echo 'JAVA SDK COMPILE PASS: UTF-8 source, Java 8 release and strict warnings'
