#!/usr/bin/env bash
# Stop at the first build in a tiny real workspace. The target must already
# belong to that workspace even on the very first invocation of each gate.
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
root="$(mktemp -d "${TMPDIR:-/tmp}/initial-owner.XXXXXXXX")"
trap 'rm -rf -- "$root"' EXIT
mkdir -p "$root"/{bin,src,scripts/lib}
cp scripts/{verify,check-client-abi,test-publication-faults}.sh "$root/scripts/"
cp scripts/lib/{gates.sh,cargo-artifacts.sh,cargo_artifact.py,cargo_target_owner.py} "$root/scripts/lib/"
cd "$root"
export REAL_CARGO
REAL_CARGO="$(command -v cargo)"
printf '[package]\nname="owner-test"\nversion="0.0.0"\nedition="2024"\n[workspace]\n' >Cargo.toml
touch src/lib.rs
unset CARGO_TARGET_DIR CARGO_BUILD_TARGET_DIR
cargo generate-lockfile --offline
# The publication graph check runs before selection of its isolated target.
printf '#!/usr/bin/env bash\nexit 0\n' >scripts/check-publication-feature.sh
printf '#!/usr/bin/env bash\nexit 42\n' >scripts/test-gate-tools.sh
cat >bin/cargo <<'EOF'
#!/usr/bin/env bash
if [[ $1 == metadata ]]; then exec "$REAL_CARGO" "$@"; fi
exit 42
EOF
chmod +x bin/cargo scripts/check-publication-feature.sh scripts/test-gate-tools.sh
export PATH="$root/bin:$PATH"
for name in verify check-client-abi test-publication-faults; do
    export CARGO_TARGET_DIR="$root/cache $name"
    target="$CARGO_TARGET_DIR"
    if [[ $name == test-publication-faults ]]; then target="$root/target/fault-injection"; fi
    marker="$target/cognivium-worktree-owner.txt"
    for scenario in unowned fresh reuse; do
        case $scenario in
            unowned) mkdir -p "$target/debug"; echo witness >"$target/debug/.cargo-lock" ;;
            fresh) rm "$target/debug/.cargo-lock" ;;
            reuse) echo witness >"$target/debug/.cargo-lock" ;;
        esac
        code=0
        bash "scripts/$name.sh" >log 2>&1 || code=$?
        if [[ $scenario == unowned ]]; then
            if [[ $code == 0 || $code == 42 || -e $marker ]] || ! grep -q 'unowned Cargo cache' log; then
                echo "$name accepted an unowned cache before the first build" >&2
                cat log >&2
                exit 1
            fi
            test "$(cat "$target/debug/.cargo-lock")" = witness
        else
            if [[ $code != 42 || ! -f $marker ]] || ! printf '%s\n' "$(pwd -P)" | cmp - "$marker"; then
                echo "$name did not prepare the workspace before building ($scenario)" >&2
                cat log >&2
                exit 1
            fi
        fi
    done
done
echo 'INITIAL CARGO OWNERSHIP PASS'
