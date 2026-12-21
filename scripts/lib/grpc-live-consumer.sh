#!/usr/bin/env bash
# Called from the repository root by the native CI and local regression gates.
prepare_grpc_live_rust_consumer() {
  local executable directory digest
  source ./scripts/lib/cargo-artifacts.sh
  executable="$(cognivium_cargo_artifact dev cognivium-client grpc_query_live example)" || return
  mkdir -p target/client-sdk || return
  directory="$(mktemp -d "$PWD/target/client-sdk/grpc-rust.XXXXXXXX")" || return
  install -m 0555 "$executable" "$directory/grpc_query_live" || return
  cmp "$executable" "$directory/grpc_query_live" || return
  digest="$(sha256sum "$directory/grpc_query_live")" || return
  export COGNIVIUM_GRPC_RUST_EXAMPLE="$directory/grpc_query_live"
  export COGNIVIUM_GRPC_RUST_EXAMPLE_SHA256="${digest%% *}"
}
