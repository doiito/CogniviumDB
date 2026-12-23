#!/usr/bin/env bash
# Sourced by the x64 release builder after selecting the native compiler.
prepare_x64_sysroot() {
  local root=$1 cache=$2 repo package digest file
  local vault=https://repo.almalinux.org/vault/9.6
  test "$(uname -m)" = x86_64
  [[ "$root" = /* && "$cache" = /* && "$root" != *[[:space:]]* ]]
  mkdir -p "$cache"
  mkdir "$root"
  while read -r repo package digest; do
    file="$cache/$package.x86_64.rpm"
    if [[ ! -e "$file" ]]; then
      curl -q --proto '=https' --proto-redir '=https' --fail --location \
        --retry 3 --connect-timeout 15 --max-time 120 \
        "$vault/$repo/x86_64/os/Packages/$package.x86_64.rpm" -o "$file"
    fi
    printf '%s  %s\n' "$digest" "$file" | sha256sum --check --strict -
    rpm2cpio "$file" | (cd "$root" && cpio --quiet -id --no-absolute-filenames)
  done <<'PACKAGES'
BaseOS glibc-2.34-168.el9_6.24 f602d089ab1c9bbf060a03589b2f920b3ffc4b6a0ae6cfca1269908924488dc0
BaseOS libgcc-11.5.0-5.el9_5.alma.1 7bd3ec130e1712442121b61b27164386006b9bfa6f0fa188316ecb35575a768f
AppStream glibc-devel-2.34-168.el9_6.24 ddb4e496d4220b45f40d0a9579962771aa218bfb4e7cdce2c02c3aeef044e0fb
AppStream glibc-headers-2.34-168.el9_6.24 2a6c6082bbe82495ee1a4b154bad1bd49a0fefc334f0264eedbafeae52e68b13
AppStream kernel-headers-5.14.0-570.62.1.el9_6 92ab223c8b08f8a34e7d10cda8f7f0ad92c23dd305a14c60ba3d051792b4b29f
PACKAGES
  local lib="$root/usr/lib64"
  mv "$root"/lib64/libgcc_s* "$lib/"
  ln -s libgcc_s.so.1 "$lib/libgcc_s.so"
  rmdir "$root/lib64"
  ln -s usr/lib64 "$root/lib64"
  use_x64_sysroot "$root"
}

use_x64_sysroot() {
  local root=$1 lib="$1/usr/lib64"
  test "$("$CC" --sysroot="$root" -B"$lib/" -print-file-name=Scrt1.o)" = "$lib/Scrt1.o"
  # Require both the headers and the loaded C runtime to match the baseline.
  "$CC" --sysroot="$root" -B"$lib/" -L"$lib" -x c - -o "$root/probe" <<'SOURCE'
#include <gnu/libc-version.h>
#include <string.h>
#if __GLIBC__ != 2 || __GLIBC_MINOR__ != 34
#error incorrect GNU libc headers
#endif
int main(void) { return strcmp(gnu_get_libc_version(), "2.34") != 0; }
SOURCE
  "$lib/ld-linux-x86-64.so.2" --inhibit-cache --library-path "$lib" "$root/probe"
  export CFLAGS="$CFLAGS --sysroot=$root -B$lib/ -L$lib"
  export CXXFLAGS="$CFLAGS"
  export RUSTFLAGS="$RUSTFLAGS -C link-arg=--sysroot=$root -C link-arg=-B$lib/ -L native=$lib"
}
