use std::env;
use std::process::Command;

const MAX_RUSTC_OUTPUT_BYTES: usize = 8 * 1024;

fn main() {
    println!("cargo:rerun-if-env-changed=RUSTC");
    println!("cargo:rerun-if-env-changed=COGNIVIUM_BUILD_REVISION");
    println!("cargo:rerun-if-env-changed=COGNIVIUM_BUILD_DIRTY");

    let rustc = env::var_os("RUSTC").expect("Cargo did not provide RUSTC");
    let output = Command::new(rustc)
        .args(["--version", "--verbose"])
        .output()
        .expect("failed to execute Cargo's rustc");
    assert!(output.status.success(), "rustc --version --verbose failed");
    assert!(
        output.stdout.len() <= MAX_RUSTC_OUTPUT_BYTES
            && output.stderr.len() <= MAX_RUSTC_OUTPUT_BYTES,
        "rustc version output exceeded the build evidence limit"
    );
    let text = std::str::from_utf8(&output.stdout).expect("rustc version output is not UTF-8");
    let release = field(text, "release: ");
    let host = field(text, "host: ");
    let commit = optional_field(text, "commit-hash: ").unwrap_or("unknown");
    emit("COGNIVIUM_BUILD_RUSTC_RELEASE", release);
    emit("COGNIVIUM_BUILD_RUSTC_HOST", host);
    emit("COGNIVIUM_BUILD_RUSTC_COMMIT", commit);

    let revision = env::var("COGNIVIUM_BUILD_REVISION").unwrap_or_default();
    if !revision.is_empty() {
        assert!(
            matches!(revision.len(), 40 | 64)
                && revision
                    .bytes()
                    .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value)),
            "COGNIVIUM_BUILD_REVISION must be 40 or 64 lowercase hexadecimal characters"
        );
    }
    let dirty = env::var("COGNIVIUM_BUILD_DIRTY").unwrap_or_default();
    assert!(
        matches!(dirty.as_str(), "" | "true" | "false"),
        "COGNIVIUM_BUILD_DIRTY must be true, false, or unset"
    );
    emit("COGNIVIUM_BUILD_REVISION", &revision);
    emit("COGNIVIUM_BUILD_DIRTY", &dirty);
    // Cargo owns OPT_LEVEL; a runtime environment label cannot change this value.
    let optimization = env::var("OPT_LEVEL").expect("Cargo did not provide OPT_LEVEL");
    assert!(matches!(
        optimization.as_str(),
        "0" | "1" | "2" | "3" | "s" | "z"
    ));
    emit("COGNIVIUM_BUILD_OPT_LEVEL", &optimization);
}

fn field<'a>(text: &'a str, prefix: &str) -> &'a str {
    optional_field(text, prefix).unwrap_or_else(|| panic!("rustc output has no {prefix} field"))
}

fn optional_field<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|line| line.strip_prefix(prefix))
        .filter(|value| !value.is_empty() && value.len() <= 256)
}

fn emit(name: &str, value: &str) {
    assert!(
        !value.contains(['\n', '\r', '\0']),
        "build evidence contains a control character"
    );
    println!("cargo:rustc-env={name}={value}");
}
