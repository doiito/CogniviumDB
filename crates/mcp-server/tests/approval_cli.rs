use std::{
    io::Write,
    process::{Command, Stdio},
};

use cognivium_mcp::approval::{ApprovalReference, ApprovalRequestDigest};

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_cognivium-mcp")
}

fn digest(input: &str) -> std::process::Output {
    let mut child = Command::new(binary())
        .arg("--digest-approval-request")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn reference_and_digest_admin_modes_need_no_database_or_secret_environment() {
    let reference = Command::new(binary())
        .arg("--generate-approval-reference")
        .env_remove("COGNIVIUM_API_TOKEN")
        .env_remove("COGNIVIUM_MCP_BASE_URL")
        .output()
        .unwrap();
    assert!(reference.status.success(), "{:?}", reference.stderr);
    assert!(reference.stderr.is_empty());
    let encoded = String::from_utf8(reference.stdout).unwrap();
    assert!(ApprovalReference::parse(encoded.trim_end()).is_ok());

    let first = digest(r#"{"z":2,"a":1}"#);
    let second = digest(r#"{ "a": 1, "z": 2 }"#);
    assert!(first.status.success(), "{:?}", first.stderr);
    assert!(second.status.success(), "{:?}", second.stderr);
    assert_eq!(first.stdout, second.stdout);
    let encoded = String::from_utf8(first.stdout).unwrap();
    assert!(ApprovalRequestDigest::parse(encoded.trim_end()).is_ok());
}

#[test]
fn ambiguous_digest_input_fails_without_echoing_private_content() {
    let private = "private-request-material";
    let output = digest(&format!(r#"{{"value":"{private}","value":2}}"#));
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains(private));
    assert!(stderr.contains("invalid or ambiguous"));
}
