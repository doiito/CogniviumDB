#![cfg(feature = "fault-injection")]

use std::{
    fs,
    io::Read as _,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::Path,
    process::{Command, ExitStatus, Stdio},
    sync::{Mutex, MutexGuard},
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_common::Digest;
use cognivium_hook_ir::{
    Action as HookAction, Clause, FailurePolicy, Field, HOOK_TRUST_STAGES, ResourceListField, Rule,
    RuleStamp, Stage, TrustHead, TrustTransitionDocument, TrustedKey, TrustedKeys,
    hook_catalog_digest,
};
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use cogniviumdb::model::{
    HookRuleChange, HookRulePublishRequest, HookTrustTransitionChange, HookTrustTransitionRequest,
};
use ring::signature::{Ed25519KeyPair, KeyPair};

const PRIVATE_POINTS: [&str; 11] = [
    "staging_created",
    "staging_written",
    "staging_synchronized",
    "staging_verified",
    "archive_published",
    "archive_synchronized",
    "archive_directory_synchronized",
    "target_revalidated",
    "target_replaced",
    "parent_synchronized",
    "target_verified",
];
const COMMIT_POINTS: [&str; 3] = ["before_wal", "after_wal", "after_state"];
const OLD_FILE: &[u8] = br#"{"format":"cognivium.hook-trust.v2","generation":"old"}"#;
const NEW_FILE: &[u8] = br#"{"format":"cognivium.hook-trust.v2","generation":"new"}"#;
static MATRIX_LOCK: Mutex<()> = Mutex::new(());

#[derive(Debug, Clone, Copy)]
enum ProcessAction {
    Error,
    Panic,
    Term,
    Kill,
}

impl ProcessAction {
    const ALL: [Self; 4] = [Self::Error, Self::Panic, Self::Term, Self::Kill];

    const fn argument(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Panic => "panic",
            Self::Term | Self::Kill => "pause",
        }
    }
}

#[test]
fn every_private_replacement_boundary_recovers_after_error_panic_term_and_kill() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in PRIVATE_POINTS {
            let temporary = persistent_temp(&format!("private-{point}-{action:?}"));
            let target = temporary.path().join("hook-trust.json");
            let candidate = temporary.path().join("hook-trust-candidate.json");
            private_file(&target, OLD_FILE);
            private_file(&candidate, NEW_FILE);
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "file",
                "--target",
                target.to_str().unwrap(),
                "--candidate",
                candidate.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            assert_private_recovery_shape(temporary.path(), &target);

            if fs::read(&target).unwrap() == OLD_FILE {
                let status = probe()
                    .args([
                        "file",
                        "--target",
                        target.to_str().unwrap(),
                        "--candidate",
                        candidate.to_str().unwrap(),
                        "--point",
                        "staging_created",
                        "--action",
                        "none",
                    ])
                    .status()
                    .unwrap();
                assert!(status.success());
            }
            assert_eq!(fs::read(&target).unwrap(), NEW_FILE);
            let archive = temporary.path().join(format!(
                ".cognivium-hook-trust-fault-{}.archive",
                Digest::blake3(OLD_FILE).value
            ));
            assert_eq!(fs::read(archive).unwrap(), OLD_FILE);
        }
    }
}

#[test]
fn hook_trust_commit_boundaries_recover_after_error_panic_term_and_kill() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in COMMIT_POINTS {
            let temporary = persistent_temp(&format!("commit-{point}-{action:?}"));
            let database = temporary.path().join("database");
            let fixture = temporary.path().join("signed-fixture.json");
            signed_commit_fixture(&fixture);
            let seed = probe()
                .args([
                    "commit-seed",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                seed.status.success(),
                "seed failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "commit-fault",
                "--directory",
                database.to_str().unwrap(),
                "--fixture",
                fixture.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            let verified = probe()
                .args([
                    "commit-verify",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                verified.status.success(),
                "verify failed after {point}/{action:?}: {}",
                String::from_utf8_lossy(&verified.stderr)
            );
            assert!(
                String::from_utf8_lossy(&verified.stdout).contains("HOOK_TRUST_COMMIT_RECOVERY")
            );
        }
    }
}

#[test]
fn hook_rule_commit_boundaries_recover_after_error_panic_term_and_kill() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in COMMIT_POINTS {
            let temporary = persistent_temp(&format!("rule-{point}-{action:?}"));
            let database = temporary.path().join("database");
            let fixture = temporary.path().join("signed-fixture.json");
            signed_commit_fixture(&fixture);
            let seed = probe()
                .args([
                    "rule-seed",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                seed.status.success(),
                "rule seed failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "rule-fault",
                "--directory",
                database.to_str().unwrap(),
                "--fixture",
                fixture.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            let verified = probe()
                .args([
                    "rule-verify",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                verified.status.success(),
                "rule verify failed after {point}/{action:?}: {}",
                String::from_utf8_lossy(&verified.stderr)
            );
            assert!(
                String::from_utf8_lossy(&verified.stdout).contains("HOOK_RULE_COMMIT_RECOVERY")
            );
        }
    }
}

#[test]
fn hooked_business_commit_boundaries_recover_after_error_panic_term_and_kill() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in COMMIT_POINTS {
            let temporary = persistent_temp(&format!("business-{point}-{action:?}"));
            let database = temporary.path().join("business");
            let fixture = temporary.path().join("signed-fixture.json");
            signed_commit_fixture(&fixture);
            let seed = probe()
                .args([
                    "business-seed",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                seed.status.success(),
                "business seed failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "business-fault",
                "--directory",
                database.to_str().unwrap(),
                "--fixture",
                fixture.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            let verified = probe()
                .args([
                    "business-verify",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                verified.status.success(),
                "business verify failed after {point}/{action:?}: {}",
                String::from_utf8_lossy(&verified.stderr)
            );
            assert!(
                String::from_utf8_lossy(&verified.stdout).contains("HOOK_BUSINESS_COMMIT_RECOVERY")
            );
        }
    }
}

#[test]
fn encrypted_hook_rule_boundaries_recover_after_error_panic_term_kill_and_hide_plaintext() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in COMMIT_POINTS {
            let temporary = persistent_temp(&format!("encrypted-rule-{point}-{action:?}"));
            let database = temporary.path().join("encrypted-rule");
            let fixture = temporary.path().join("signed-fixture.json");
            signed_commit_fixture(&fixture);
            let seed = probe()
                .args([
                    "encrypted-rule-seed",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                seed.status.success(),
                "encrypted Rule seed failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "encrypted-rule-fault",
                "--directory",
                database.to_str().unwrap(),
                "--fixture",
                fixture.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            let needles = encrypted_rule_needles(&fixture);
            assert_tree_omits_streaming(&database, &needles);

            let expected = if point == "before_wal" { "1" } else { "2" };
            let verified = probe()
                .args([
                    "encrypted-rule-verify",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                    "--expected-recovered-head",
                    expected,
                ])
                .output()
                .unwrap();
            assert!(
                verified.status.success(),
                "encrypted Rule verify failed after {point}/{action:?}: {}",
                String::from_utf8_lossy(&verified.stderr)
            );
            assert!(
                String::from_utf8_lossy(&verified.stdout).contains("ENCRYPTED_HOOK_RULE_RECOVERY")
            );
            assert_tree_omits_streaming(&database, &needles);
        }
    }
}

#[test]
fn encrypted_hooked_business_boundaries_recover_after_all_terminals_and_hide_plaintext() {
    let _serial = matrix_guard();
    for action in ProcessAction::ALL {
        for point in COMMIT_POINTS {
            let temporary = persistent_temp(&format!("encrypted-business-{point}-{action:?}"));
            let database = temporary.path().join("encrypted-business");
            let fixture = temporary.path().join("signed-fixture.json");
            signed_commit_fixture(&fixture);
            let seed = probe()
                .args([
                    "encrypted-business-seed",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                seed.status.success(),
                "encrypted business seed failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
            let marker = temporary.path().join("fault-ready");
            let mut command = probe();
            command.args([
                "encrypted-business-fault",
                "--directory",
                database.to_str().unwrap(),
                "--fixture",
                fixture.to_str().unwrap(),
                "--point",
                point,
                "--action",
                action.argument(),
                "--marker",
                marker.to_str().unwrap(),
            ]);
            let status = run_fault(&mut command, action, &marker);
            assert_fault_status(status, action);
            let needles = encrypted_business_needles(&fixture);
            assert_tree_omits_streaming(&database, &needles);

            let expected = if point == "before_wal" { "4" } else { "5" };
            let verified = probe()
                .args([
                    "encrypted-business-verify",
                    "--directory",
                    database.to_str().unwrap(),
                    "--fixture",
                    fixture.to_str().unwrap(),
                    "--expected-recovered-head",
                    expected,
                ])
                .output()
                .unwrap();
            assert!(
                verified.status.success(),
                "encrypted business verify failed after {point}/{action:?}: {}",
                String::from_utf8_lossy(&verified.stderr)
            );
            assert!(
                String::from_utf8_lossy(&verified.stdout)
                    .contains("ENCRYPTED_HOOK_BUSINESS_RECOVERY")
            );
            assert_tree_omits_streaming(&database, &needles);
        }
    }
}

fn run_fault(command: &mut Command, action: ProcessAction, marker: &Path) -> ExitStatus {
    match action {
        ProcessAction::Error | ProcessAction::Panic => command.output().unwrap().status,
        ProcessAction::Term | ProcessAction::Kill => {
            let child = command
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut child = ChildGuard(child);
            wait_for_pause_marker(&mut child, marker).unwrap();
            signal_and_wait(
                &mut child,
                if matches!(action, ProcessAction::Term) {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                },
            )
            .unwrap()
        }
    }
}

fn assert_fault_status(status: ExitStatus, action: ProcessAction) {
    match action {
        ProcessAction::Error => assert_eq!(status.code(), Some(1)),
        ProcessAction::Panic => assert_eq!(status.code(), Some(101)),
        ProcessAction::Term => assert_eq!(status.signal(), Some(15)),
        ProcessAction::Kill => assert_eq!(status.signal(), Some(9)),
    }
}

fn assert_private_recovery_shape(parent: &Path, target: &Path) {
    let target_bytes = fs::read(target).unwrap();
    assert!(target_bytes == OLD_FILE || target_bytes == NEW_FILE);
    serde_json::from_slice::<serde_json::Value>(&target_bytes).unwrap();
    for entry in fs::read_dir(parent).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(".cognivium-hook-trust-fault-") {
            continue;
        }
        let metadata = fs::symlink_metadata(entry.path()).unwrap();
        assert!(metadata.is_file());
        assert_eq!(metadata.mode() & 0o777, 0o600);
        assert_eq!(metadata.nlink(), 1);
        assert!(metadata.len() <= 64 * 1024);
        if name.ends_with(".archive") {
            assert_eq!(fs::read(entry.path()).unwrap(), OLD_FILE);
        }
    }
}

fn encrypted_rule_needles(fixture: &Path) -> Vec<Vec<u8>> {
    let fixture: serde_json::Value = serde_json::from_slice(&fs::read(fixture).unwrap()).unwrap();
    let mut needles = fixture_documents(&fixture, &["old_rule", "retired_rule", "next_rule"]);
    needles.extend(
        [
            "encrypted-hook-rule-policy",
            "encrypted-hook-rule-generation-one",
            "encrypted-hook-rule-generation-two",
            "security.hook.publish",
            "security.hook.changed",
        ]
        .map(|value| value.as_bytes().to_vec()),
    );
    needles
}

fn encrypted_business_needles(fixture: &Path) -> Vec<Vec<u8>> {
    let fixture: serde_json::Value = serde_json::from_slice(&fs::read(fixture).unwrap()).unwrap();
    let mut needles = fixture_documents(
        &fixture,
        &["resource_gate_rule", "trigger_rule", "event_rule"],
    );
    needles.extend(
        [
            "hook-transaction-probe",
            "encrypted-hook-business-idempotency-marker",
            "encrypted-hook-business-resource",
            "urn:encrypted:hook:transaction-recovery:payload-marker",
            "encrypted-type-z-marker",
            " encrypted-type-a-marker",
            "encrypted-type-b-marker",
            "reviewed",
            "search-index",
        ]
        .map(|value| value.as_bytes().to_vec()),
    );
    needles
}

fn fixture_documents(fixture: &serde_json::Value, names: &[&str]) -> Vec<Vec<u8>> {
    names
        .iter()
        .map(|name| {
            fixture[*name]["change"]["document"]
                .as_str()
                .unwrap()
                .as_bytes()
                .to_vec()
        })
        .collect()
}

fn assert_tree_omits_streaming(root: &Path, needles: &[Vec<u8>]) {
    assert!(!needles.is_empty() && needles.iter().all(|needle| !needle.is_empty()));
    let maximum = needles.iter().map(Vec::len).max().unwrap();
    let mut directories = vec![root.to_path_buf()];
    let mut files = 0_u64;
    let mut bytes = 0_u64;
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory).expect("read encrypted database tree") {
            let path = entry.expect("read encrypted database entry").path();
            let metadata = fs::symlink_metadata(&path).expect("inspect encrypted database entry");
            let kind = metadata.file_type();
            if kind.is_dir() {
                directories.push(path);
                continue;
            }
            assert!(
                kind.is_file(),
                "encrypted database tree has a special entry"
            );
            files = files.checked_add(1).expect("file count overflow");
            let mut file = fs::File::open(&path).expect("open encrypted database file");
            let mut buffer = [0_u8; 64 * 1024];
            let mut overlap = Vec::with_capacity(maximum.saturating_sub(1));
            let mut window = Vec::with_capacity(buffer.len() + maximum.saturating_sub(1));
            loop {
                let count = file
                    .read(&mut buffer)
                    .expect("stream encrypted database file");
                if count == 0 {
                    break;
                }
                bytes = bytes
                    .checked_add(u64::try_from(count).unwrap())
                    .expect("database byte count overflow");
                window.clear();
                window.extend_from_slice(&overlap);
                window.extend_from_slice(&buffer[..count]);
                for needle in needles {
                    assert!(
                        !window
                            .windows(needle.len())
                            .any(|candidate| candidate == needle),
                        "encrypted database tree exposed plaintext in {}",
                        path.display()
                    );
                }
                let retained = maximum.saturating_sub(1).min(window.len());
                overlap.clear();
                overlap.extend_from_slice(&window[window.len() - retained..]);
            }
        }
    }
    assert!(
        files > 0 && bytes > 0,
        "encrypted database tree was not scanned"
    );
}

fn probe() -> Command {
    Command::new(env!("CARGO_BIN_EXE_cognivium-hook-trust-fault-probe"))
}

fn persistent_temp(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("hook-trust-{label}."))
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap()
}

fn private_file(path: &Path, bytes: &[u8]) {
    use std::os::unix::fs::PermissionsExt;

    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn signed_commit_fixture(path: &Path) {
    let old = Ed25519KeyPair::from_seed_unchecked(&[171; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[172; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-old".into(),
            public_key: old.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-next".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    let old_rule = signed_rule(&old, "key-old", 1, None);
    let old_signature = STANDARD_NO_PAD
        .decode(old_rule.change.signature_base64.as_bytes())
        .unwrap();
    let verified = roots
        .verify_rule(
            old_rule.change.document.as_bytes(),
            &old_signature,
            "tenant-a",
            "key-old",
            Stage::ResourceWrite,
            1,
        )
        .unwrap();
    let old_stamp = RuleStamp {
        generation: verified.generation(),
        digest: *verified.digest(),
    };
    let stamps =
        HOOK_TRUST_STAGES.map(|stage| (stage == Stage::ResourceWrite).then_some(old_stamp));
    let catalog_digest = hook_catalog_digest("tenant-a", stamps).unwrap();
    let genesis = TrustHead::genesis("key-old");
    let document = TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 1,
        expected_previous_generation: genesis.generation(),
        expected_previous_digest: genesis.transition_digest().copied(),
        previous_key_id: genesis.active_key_id().into(),
        next_key_id: "key-next".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "key-next").unwrap(),
        catalog_digest,
    };
    let transition_document = serde_json::to_string(&document).unwrap();
    let mut transition_signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
    transition_signed.extend_from_slice(transition_document.as_bytes());
    let transition = HookTrustTransitionRequest {
        change: HookTrustTransitionChange {
            document: transition_document,
            previous_signature_base64: STANDARD_NO_PAD
                .encode(old.sign(&transition_signed).as_ref()),
            next_signature_base64: STANDARD_NO_PAD.encode(next.sign(&transition_signed).as_ref()),
        },
        deadline_ms: 30_000,
    };
    let retired_rule = signed_rule(&old, "key-old", 2, Some(old_stamp));
    let next_rule = signed_rule(&next, "key-next", 2, Some(old_stamp));
    let resource_gate_rule = signed_business_rule(
        &old,
        Stage::ResourceWrite,
        vec![Clause {
            field: Field::Subject,
            equals: "creator".into(),
        }],
        HookAction::CanonicalizeResourceList {
            field: ResourceListField::Types,
        },
    );
    let trigger_rule = signed_business_rule(
        &old,
        Stage::ResourceTrigger,
        vec![Clause {
            field: Field::ResourceKind,
            equals: "resource".into(),
        }],
        HookAction::TagAudit {
            tag: "reviewed".into(),
        },
    );
    let event_rule = signed_business_rule(
        &old,
        Stage::Event,
        vec![Clause {
            field: Field::EventType,
            equals: "resource.changed".into(),
        }],
        HookAction::RouteOutbox {
            route: "search-index".into(),
        },
    );
    let fixture = serde_json::json!({
        "old_public_key_base64": STANDARD_NO_PAD.encode(old.public_key().as_ref()),
        "next_public_key_base64": STANDARD_NO_PAD.encode(next.public_key().as_ref()),
        "old_rule": old_rule,
        "retired_rule": retired_rule,
        "next_rule": next_rule,
        "resource_gate_rule": resource_gate_rule,
        "trigger_rule": trigger_rule,
        "event_rule": event_rule,
        "transition": transition,
    });
    private_file(path, &serde_json::to_vec_pretty(&fixture).unwrap());
}

fn signed_business_rule(
    signer: &Ed25519KeyPair,
    stage: Stage,
    clauses: Vec<Clause>,
    action: HookAction,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-old".into(),
        generation: 1,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage,
        expires_at_unix_ms: u64::MAX - 1,
        failure: FailurePolicy::Reject,
        clauses,
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    HookRulePublishRequest {
        change: HookRuleChange {
            document,
            signature_base64: STANDARD_NO_PAD.encode(signer.sign(&signed).as_ref()),
            key_id: "key-old".into(),
            stage,
        },
        deadline_ms: 30_000,
    }
}

fn signed_rule(
    signer: &Ed25519KeyPair,
    key_id: &str,
    generation: u64,
    previous: Option<RuleStamp>,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: key_id.into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::MAX - 1,
        failure: FailurePolicy::Reject,
        clauses: Vec::new(),
        action: HookAction::Reject,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    HookRulePublishRequest {
        change: HookRuleChange {
            document,
            signature_base64: STANDARD_NO_PAD.encode(signer.sign(&signed).as_ref()),
            key_id: key_id.into(),
            stage: Stage::ResourceWrite,
        },
        deadline_ms: 30_000,
    }
}

fn matrix_guard() -> MutexGuard<'static, ()> {
    MATRIX_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
