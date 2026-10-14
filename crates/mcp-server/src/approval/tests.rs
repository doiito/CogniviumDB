use std::sync::{Arc, Barrier};

use cognivium_credentials::BearerCredential;
use serde_json::{Value, json};

use super::grant_file::ApprovalConfigurationErrorKind;
use super::*;

const REFERENCE: &str = "cogap_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const APPROVAL_TOKEN: &str = "approval-private-token-123";

fn request_value() -> Value {
    json!({"expected_revision": 7, "reason": "legal hold"})
}

fn request_digest() -> ApprovalRequestDigest {
    ApprovalRequestDigest::for_value(&request_value()).unwrap()
}

fn grant_json(reference: &str, tool: &str, token: &str, not_before: u64, expires: u64) -> Value {
    json!({
        "reference": reference,
        "tool": tool,
        "deletion_id": "deletion:alpha",
        "request_digest": request_digest().encode(),
        "not_before_unix_seconds": not_before,
        "expires_at_unix_seconds": expires,
        "approval_bearer_token": token,
    })
}

fn envelope(grants: Vec<Value>) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": "cognivium.mcp-approval-grants.v1",
        "grants": grants,
    }))
    .unwrap()
}

fn provider() -> GrantFileApprovalProvider {
    GrantFileApprovalProvider::from_json(&envelope(vec![grant_json(
        REFERENCE,
        DELETION_HOLD_ESTABLISH_TOOL,
        APPROVAL_TOKEN,
        1_000,
        1_100,
    )]))
    .unwrap()
}

fn approval_request<'a>(reference: &'a ApprovalReference, now: u64) -> ApprovalRequest<'a> {
    ApprovalRequest {
        operation: ApprovalOperation::DeletionHoldEstablish,
        deletion_id: "deletion:alpha",
        request_digest: request_digest(),
        approval_reference: reference,
        now_unix_seconds: now,
    }
}

#[test]
fn references_have_one_fixed_random_format_and_redact_formatting() {
    let parsed = ApprovalReference::parse(REFERENCE).unwrap();
    assert_eq!(parsed.expose(), REFERENCE);
    assert_eq!(format!("{parsed}"), "[REDACTED]");
    assert!(!format!("{parsed:?}").contains(REFERENCE));
    for invalid in [
        "",
        "cogap_0123",
        "cogap_0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef",
        "wrong_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "cogap_g123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    ] {
        assert!(ApprovalReference::parse(invalid).is_err(), "{invalid}");
    }
    let first = ApprovalReference::generate().unwrap();
    let second = ApprovalReference::generate().unwrap();
    assert_eq!(first.expose().len(), reference::APPROVAL_REFERENCE_BYTES);
    assert!(ApprovalReference::parse(first.expose()).is_ok());
    assert_ne!(first, second);
}

#[test]
fn canonical_digest_sorts_object_keys_but_preserves_values_and_array_order() {
    let left = digest_request_json(br#"{"z":[1,2],"a":{"y":true,"x":"v"}}"#).unwrap();
    let reordered = digest_request_json(br#"{ "a" : {"x":"v","y":true}, "z" : [1,2] }"#).unwrap();
    let array_changed = digest_request_json(br#"{"a":{"x":"v","y":true},"z":[2,1]}"#).unwrap();
    assert_eq!(left, reordered);
    assert_ne!(left, array_changed);
    let encoded = left.encode();
    assert_eq!(
        encoded,
        "blake3:9186f88c783a33ce0c186ce500f355c083496d71f2cf4da2a4021e81edd7f5f4"
    );
    assert_eq!(ApprovalRequestDigest::parse(&encoded).unwrap(), left);
    assert_eq!(format!("{left}"), "[REDACTED]");
    assert!(!format!("{left:?}").contains(&encoded));
    for invalid in [
        br#"[]"#.as_slice(),
        br#"{"a":1,"\u0061":2}"#,
        b"\xef\xbb\xbf{}",
        br#"{} true"#,
    ] {
        assert!(digest_request_json(invalid).is_err());
    }
}

#[test]
fn grant_resolve_matches_every_bound_field_and_half_open_time() {
    let provider = provider();
    let reference = ApprovalReference::parse(REFERENCE).unwrap();
    for now in [1_000, 1_099] {
        assert_eq!(
            provider
                .resolve(&approval_request(&reference, now))
                .unwrap()
                .expose(),
            APPROVAL_TOKEN
        );
    }
    for now in [999, 1_100] {
        assert_eq!(
            provider
                .resolve(&approval_request(&reference, now))
                .unwrap_err()
                .kind(),
            ApprovalErrorKind::Denied
        );
    }

    let other_reference = ApprovalReference::parse(
        "cogap_1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let mut cases = vec![approval_request(&other_reference, 1_050)];
    let mut wrong_tool = approval_request(&reference, 1_050);
    wrong_tool.operation = ApprovalOperation::DeletionHoldRelease;
    cases.push(wrong_tool);
    let mut wrong_id = approval_request(&reference, 1_050);
    wrong_id.deletion_id = "deletion:other";
    cases.push(wrong_id);
    let mut wrong_digest = approval_request(&reference, 1_050);
    wrong_digest.request_digest =
        ApprovalRequestDigest::for_value(&json!({"expected_revision":8})).unwrap();
    cases.push(wrong_digest);
    for request in cases {
        assert_eq!(
            provider.resolve(&request).unwrap_err().kind(),
            ApprovalErrorKind::Denied
        );
    }
    let rendered = format!("{provider:?}");
    assert!(!rendered.contains(REFERENCE));
    assert!(!rendered.contains(APPROVAL_TOKEN));
    assert!(!rendered.contains("deletion:alpha"));
}

#[test]
fn grant_json_rejects_ambiguity_schema_duplicates_limits_and_secrets_without_echo() {
    let duplicate_key =
        r#"{"schema":"cognivium.mcp-approval-grants.v1","schema":"other","grants":[]}"#;
    assert_eq!(
        GrantFileApprovalProvider::from_json(duplicate_key.as_bytes())
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Json
    );

    let mut unknown = serde_json::from_slice::<Value>(&envelope(vec![grant_json(
        REFERENCE,
        DELETION_HOLD_ESTABLISH_TOOL,
        APPROVAL_TOKEN,
        1,
        2,
    )]))
    .unwrap();
    unknown["unexpected"] = json!(true);
    assert_eq!(
        GrantFileApprovalProvider::from_json(&serde_json::to_vec(&unknown).unwrap())
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Schema
    );

    let duplicate = envelope(vec![
        grant_json(
            REFERENCE,
            DELETION_HOLD_ESTABLISH_TOOL,
            APPROVAL_TOKEN,
            1,
            2,
        ),
        grant_json(
            REFERENCE,
            DELETION_HOLD_RELEASE_TOOL,
            "second-private-token",
            1,
            2,
        ),
    ]);
    let error = GrantFileApprovalProvider::from_json(&duplicate).unwrap_err();
    assert_eq!(
        error.kind(),
        ApprovalConfigurationErrorKind::DuplicateReference
    );
    let rendered = format!("{error:?} {error}");
    assert!(!rendered.contains(REFERENCE));
    assert!(!rendered.contains(APPROVAL_TOKEN));

    for grant in [
        grant_json(REFERENCE, "unknown", APPROVAL_TOKEN, 1, 2),
        grant_json(REFERENCE, DELETION_HOLD_ESTABLISH_TOOL, "short", 1, 2),
        grant_json(
            REFERENCE,
            DELETION_HOLD_ESTABLISH_TOOL,
            APPROVAL_TOKEN,
            2,
            2,
        ),
        grant_json(
            REFERENCE,
            DELETION_HOLD_ESTABLISH_TOOL,
            APPROVAL_TOKEN,
            1,
            3_602,
        ),
    ] {
        assert_eq!(
            GrantFileApprovalProvider::from_json(&envelope(vec![grant]))
                .unwrap_err()
                .kind(),
            ApprovalConfigurationErrorKind::Grant
        );
    }
    assert_eq!(
        GrantFileApprovalProvider::from_json(&envelope(Vec::new()))
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Schema
    );

    let too_many: Vec<_> = (0..=1_024)
        .map(|index| {
            grant_json(
                &format!("cogap_{index:064x}"),
                DELETION_HOLD_ESTABLISH_TOOL,
                APPROVAL_TOKEN,
                1,
                2,
            )
        })
        .collect();
    assert_eq!(
        GrantFileApprovalProvider::from_json(&envelope(too_many))
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Limit
    );

    let exact_limit: Vec<_> = (0..1_024)
        .map(|index| {
            grant_json(
                &format!("cogap_{index:064x}"),
                DELETION_HOLD_ESTABLISH_TOOL,
                APPROVAL_TOKEN,
                1,
                3_601,
            )
        })
        .collect();
    assert_eq!(
        GrantFileApprovalProvider::from_json(&envelope(exact_limit))
            .unwrap()
            .grant_count(),
        1_024
    );
}

#[test]
fn grant_json_structural_and_byte_budgets_precede_typed_decode() {
    let deeply_nested = br#"[[[[[[[[[null]]]]]]]]]"#;
    assert_eq!(
        GrantFileApprovalProvider::from_json(deeply_nested)
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Json
    );
    let node_bomb = format!("[{}]", vec!["null"; 16_384].join(","));
    assert_eq!(
        GrantFileApprovalProvider::from_json(node_bomb.as_bytes())
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Json
    );
    let byte_bomb = vec![b' '; super::grant_file::MAX_APPROVAL_GRANT_FILE_BYTES as usize + 1];
    assert_eq!(
        GrantFileApprovalProvider::from_json(&byte_bomb)
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Json
    );

    let digest = request_digest().encode().to_uppercase();
    let invalid = json!({
        "schema": "cognivium.mcp-approval-grants.v1",
        "grants": [{
            "reference": REFERENCE,
            "tool": DELETION_HOLD_ESTABLISH_TOOL,
            "deletion_id": "deletion:\u{0}alpha",
            "request_digest": digest,
            "not_before_unix_seconds": 1,
            "expires_at_unix_seconds": 2,
            "approval_bearer_token": APPROVAL_TOKEN,
        }]
    });
    assert_eq!(
        GrantFileApprovalProvider::from_json(&serde_json::to_vec(&invalid).unwrap())
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Grant
    );
}

#[cfg(unix)]
#[test]
fn grant_private_file_enforces_mode_and_link_policy() {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("grants.json");
    fs::write(
        &path,
        envelope(vec![grant_json(
            REFERENCE,
            DELETION_HOLD_ESTABLISH_TOOL,
            APPROVAL_TOKEN,
            1,
            2,
        )]),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        GrantFileApprovalProvider::from_private_file(&path)
            .unwrap()
            .grant_count(),
        1
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        GrantFileApprovalProvider::from_private_file(&path)
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Source
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let alias = root.path().join("alias.json");
    symlink(&path, &alias).unwrap();
    assert_eq!(
        GrantFileApprovalProvider::from_private_file(&alias)
            .unwrap_err()
            .kind(),
        ApprovalConfigurationErrorKind::Source
    );
}

#[derive(Debug)]
struct BlockingProvider {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
}

impl ApprovalProvider for BlockingProvider {
    fn resolve(&self, _request: &ApprovalRequest<'_>) -> Result<BearerCredential, ApprovalError> {
        self.entered.wait();
        self.release.wait();
        Err(ApprovalError::new(ApprovalErrorKind::Denied))
    }
}

#[test]
fn broker_concurrency_is_independent_bounded_and_drop_restores_capacity() {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let broker = ApprovalBroker::new(
        Arc::new(BlockingProvider {
            entered: entered.clone(),
            release: release.clone(),
        }),
        1,
    )
    .unwrap();
    let worker = broker.clone();
    let handle = std::thread::spawn(move || {
        let reference = ApprovalReference::parse(REFERENCE).unwrap();
        worker.resolve(&approval_request(&reference, 1_050))
    });
    entered.wait();
    let reference = ApprovalReference::parse(REFERENCE).unwrap();
    assert_eq!(
        broker
            .resolve(&approval_request(&reference, 1_050))
            .unwrap_err()
            .kind(),
        ApprovalErrorKind::Busy
    );
    release.wait();
    assert_eq!(
        handle.join().unwrap().unwrap_err().kind(),
        ApprovalErrorKind::Denied
    );
    assert_eq!(
        ApprovalBroker::new(Arc::new(DenyApprovalProvider), 0)
            .unwrap_err()
            .kind(),
        ApprovalErrorKind::InvalidRequest
    );
    assert_eq!(
        ApprovalBroker::new(
            Arc::new(DenyApprovalProvider),
            MAX_CONCURRENT_APPROVAL_RESOLVES + 1,
        )
        .unwrap_err()
        .kind(),
        ApprovalErrorKind::InvalidRequest
    );
}
