#!/usr/bin/env bash
set -euo pipefail
: "${VERSION:?}" "${ARCH:?}" "${GITHUB_SHA:?}" "${GITHUB_REPOSITORY:?}"
bash scripts/release/version.sh "$VERSION" >/dev/null
case "$ARCH:$(uname -m)" in
  amd64:x86_64) platform=x64; machine='Advanced Micro Devices X86-64' ;;
  arm64:aarch64) platform=arm64; machine='AArch64' ;;
  *) echo "Expected a native Linux runner" >&2; exit 1 ;;
esac
export LC_ALL=C
test "$(uname -s)" = Linux
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
test "$(rustc --version | cut -d' ' -f2)" = 1.98.1
source scripts/lib/gates.sh
configure_native_gcc_14_2
python3 -B scripts/check-public-export.py
python3 -B scripts/lib/cargo_target_owner.py prepare '' --
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
export RUSTFLAGS="--remap-path-prefix=$PWD=project --remap-path-prefix=$cargo_home=cargo --remap-path-prefix=$HOME=builder"
export CFLAGS="-ffile-prefix-map=$PWD=project -ffile-prefix-map=$HOME=builder"
export CXXFLAGS="$CFLAGS"
if [[ "$ARCH" == amd64 ]]; then
  python3 -B scripts/tests/test_linux_release_abi.py
  source scripts/release/x64-sysroot.sh
  sysroot="$PWD/target/release-sysroot"
  prepare_x64_sysroot "$sysroot" "$PWD/target/release-rpms"
fi
cargo build --locked --profile production --bin cogniviumd
binary=target/production/cogniviumd
test "$(readelf -h "$binary" | awk -F': *' '/Machine:/{print $2}')" = "$machine"
if [[ "$ARCH" == amd64 ]]; then
  python3 -B scripts/check-linux-release-abi.py "$binary" --expected-arch x86-64 --max-glibc 2.34
  python3 -B scripts/release/check-x64-runtime.py "$binary" "$sysroot"
fi
"$binary" --help >/dev/null
python3 -B scripts/check-public-export.py --binary "$binary"
PATH="$PWD/target/production:$PATH" python3 -B integrations/demo.py --check
package="cogniviumdb-$VERSION-linux-$platform"
image="cognivium-local:$ARCH"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/$package" "$work/context" dist
install -m755 "$binary" "$work/$package/cogniviumd"
install -m644 LICENSE "$work/$package/"
printf '%s\n' "$GITHUB_SHA" > "$work/$package/REVISION"
tar --sort=name --mtime="@$(git log -1 --format=%ct)" --owner=0 --group=0 --numeric-owner \
  -C "$work" -cf - "$package" | gzip -n >"dist/$package.tar.gz"
tar -xzOf "dist/$package.tar.gz" "$package/cogniviumd" | cmp - "$binary"
install -m755 "$binary" "$work/context/cogniviumd"
docker buildx build --load --provenance=false --platform "linux/$ARCH" \
  --build-arg SERVER_SOURCE=packaged --label "org.opencontainers.image.version=$VERSION" \
  --label "org.opencontainers.image.source=https://github.com/$GITHUB_REPOSITORY" \
  --label "org.opencontainers.image.revision=$GITHUB_SHA" \
  --label "org.opencontainers.image.licenses=Apache-2.0" \
  --tag "$image" -f Dockerfile "$work/context"
test "$(docker image inspect --format '{{.Architecture}}' "$image")" = "$ARCH"
bash scripts/release/smoke-image.sh "$image" "$binary"
docker save -o "dist/$ARCH.tar" "$image"
(cd dist; sha256sum "$package.tar.gz" "$ARCH.tar" > "$ARCH.sha256")
