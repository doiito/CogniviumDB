#!/usr/bin/env bash
set -euo pipefail

case "$(uname -m)" in
  x86_64 | amd64)
    native='x86-64'
    other='arm64'
    ;;
  aarch64 | arm64)
    native='arm64'
    other='x86-64'
    ;;
  *)
    echo 'native architecture self-test requires x86-64 or ARM64' >&2
    exit 1
    ;;
esac

positive="$(COGNIVIUM_EXPECTED_NATIVE_ARCH="${native}" ./scripts/check-native-architecture.sh)"
[[ "${positive}" == 'NATIVE ARCHITECTURE PASS:'* ]]

if COGNIVIUM_EXPECTED_NATIVE_ARCH="${other}" ./scripts/check-native-architecture.sh >/dev/null 2>&1; then
  echo 'native architecture gate accepted the opposite architecture' >&2
  exit 1
fi
if COGNIVIUM_EXPECTED_NATIVE_ARCH=unknown ./scripts/check-native-architecture.sh >/dev/null 2>&1; then
  echo 'native architecture gate accepted an unknown architecture' >&2
  exit 1
fi
if env -u COGNIVIUM_EXPECTED_NATIVE_ARCH ./scripts/check-native-architecture.sh >/dev/null 2>&1; then
  echo 'native architecture gate accepted a missing expectation' >&2
  exit 1
fi

echo "NATIVE ARCHITECTURE TEST PASS: native=${native}; mismatch, unknown and missing expectations rejected"
