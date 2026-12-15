#![cfg(unix)]

use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_common::Deadline;
use cognivium_hook_ir::{Action, FailurePolicy, Rule, Stage, TrustedKey, TrustedKeys};
use cognivium_replication_api::{LineageId, SourceId};
use cogniviumdb::engine::{
    ObjectPolicyPrincipal, ObjectPolicyRequestScope, ReplicationExportEncoding,
};
use cogniviumdb::model::{HookRuleChange, HookRulePublishRequest, ObjectPolicyPublishRequest};
use cogniviumdb::{
    Database, DatabaseConfig, ReplicationExportRequest, ReplicationSourceEnableRequest,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};

fn private(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn seed_arguments<'a>(path: &'a Path, backup: &'a Path) -> Vec<&'a str> {
    vec![
        "seed",
        "--replica-root",
        path.to_str().unwrap(),
        "--backup",
        backup.to_str().unwrap(),
        "--lineage",
        "hook-lineage",
        "--source",
        "hook-source",
        "--term",
        "1",
    ]
}

#[test]
fn daemon_and_replica_admin_require_matching_private_hook_trust_file() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("db");
    let trust = root.path().join("hook-trust.json");
    let wrong = root.path().join("wrong-trust.json");
    let planned_v2 = root.path().join("planned-hook-trust-v2.json");
    let key = Ed25519KeyPair::from_seed_unchecked(&[97; 32]).unwrap();
    let other = Ed25519KeyPair::from_seed_unchecked(&[98; 32]).unwrap();
    let trust_document = |public_key: &[u8]| {
        serde_json::json!({
        "format":"cognivium.hook-trust.v1",
        "roots":[{"tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(public_key)}]
    }).to_string()
    };
    private(&trust, &trust_document(key.public_key().as_ref()));
    private(&wrong, &trust_document(other.public_key().as_ref()));
    private(
        &planned_v2,
        &serde_json::json!({
            "format":"cognivium.hook-trust.v2",
            "roots":[
                {"tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())},
                {"tenant":"tenant-a","key_id":"key-2","public_key_base64":STANDARD_NO_PAD.encode(other.public_key().as_ref())}
            ],
            "lineages":[{
                "tenant":"tenant-a",
                "genesis_key_id":"key-1",
                "accepted_heads":[
                    {"generation":0,"active_key_id":"key-1"},
                    {"generation":1,"transition_digest_base64":STANDARD_NO_PAD.encode([9; 32]),"active_key_id":"key-2"}
                ]
            }]
        })
        .to_string(),
    );
    let mut config = DatabaseConfig::new(&data);
    config.hook_trust_roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let db = Database::open(config).unwrap();
    let principal = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [19; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    db.publish_object_policy(
        &principal,
        "policy",
        &ObjectPolicyPublishRequest {
            document: serde_json::json!({
                "format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":1,
                "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage"],
                    "selector":{"subjects":["admin"],"kinds":["security_policy"]},
                    "fields":{"all":true,"names":[]}}]
            })
            .to_string(),
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let document = serde_json::to_string(&Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        generation: 1,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::try_from(cogniviumdb::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: Vec::new(),
        action: Action::Reject,
    })
    .unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut first_digest = [0_u8; 32];
    first_digest.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    db.publish_hook_rule(
        &principal,
        "hook",
        &HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                key_id: "key-1".into(),
                stage: Stage::ResourceWrite,
            },
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let backup = root.path().join("hook-backup");
    let seed_head = db.metrics().unwrap().commit_seq;
    db.backup(&backup).unwrap();
    db.enable_replication_source(ReplicationSourceEnableRequest {
        backup_directory: backup.clone(),
        lineage_id: LineageId::parse("hook-lineage").unwrap(),
        source_id: SourceId::parse("hook-source").unwrap(),
        term: 1,
    })
    .unwrap();
    let next_document = serde_json::to_string(&Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        generation: 2,
        expected_previous_generation: Some(1),
        expected_previous_digest: Some(first_digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::try_from(cogniviumdb::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: Vec::new(),
        action: Action::Revoke,
    })
    .unwrap();
    let mut next_signed = b"cognivium-hook-ir-v1\0".to_vec();
    next_signed.extend_from_slice(next_document.as_bytes());
    db.publish_hook_rule(
        &principal,
        "hook-revoke",
        &HookRulePublishRequest {
            change: HookRuleChange {
                document: next_document,
                signature_base64: STANDARD_NO_PAD.encode(key.sign(&next_signed).as_ref()),
                key_id: "key-1".into(),
                stage: Stage::ResourceWrite,
            },
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let target_head = db.metrics().unwrap().commit_seq;
    assert_eq!(target_head, seed_head + 1);
    db.export_replication_package(
        ReplicationExportRequest {
            last_commit_seq: Some(target_head),
            target_page_bytes: 16 * 1024,
            maximum_pages: 32,
            maximum_payload_bytes: 1024 * 1024,
            encoding: ReplicationExportEncoding::raw(),
        },
        Deadline::after(std::time::Duration::from_secs(60)),
    )
    .unwrap()
    .unwrap();
    drop(db);
    let run = |trust_file: Option<&Path>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_cogniviumd"));
        command.arg("verify").arg("--data-dir").arg(&data);
        if let Some(path) = trust_file {
            command.arg("--hook-trust-file").arg(path);
        }
        command.output().unwrap()
    };
    let valid = run(Some(&trust));
    assert!(
        valid.status.success(),
        "{}",
        String::from_utf8_lossy(&valid.stderr)
    );
    for invalid in [None, Some(wrong.as_path())] {
        let output = run(invalid);
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains(&STANDARD_NO_PAD.encode(key.public_key().as_ref())));
    }
    let planned = run(Some(&planned_v2));
    assert!(
        planned.status.success(),
        "{}",
        String::from_utf8_lossy(&planned.stderr)
    );

    let bad_migration = root.path().join("bad-migration.json");
    private(&bad_migration, &trust_document(key.public_key().as_ref()));
    let before_bad_migration = fs::read(&bad_migration).unwrap();
    let bad = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "hook-trust",
            "--data-dir",
            data.to_str().unwrap(),
            "migrate",
            "--genesis",
            "tenant-a=missing-key",
            "--hook-trust-file",
            bad_migration.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert_eq!(fs::read(&bad_migration).unwrap(), before_bad_migration);

    let migrated_trust = root.path().join("migrated-hook-trust.json");
    private(&migrated_trust, &trust_document(key.public_key().as_ref()));
    let migrated = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "hook-trust",
            "--data-dir",
            data.to_str().unwrap(),
            "migrate",
            "--genesis",
            "tenant-a=key-1",
            "--hook-trust-file",
            migrated_trust.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        migrated.status.success(),
        "{}",
        String::from_utf8_lossy(&migrated.stderr)
    );
    let migrated_receipt: serde_json::Value = serde_json::from_slice(&migrated.stdout).unwrap();
    assert_eq!(migrated_receipt["operation"], "migrate");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(&migrated_trust).unwrap()).unwrap()["format"],
        "cognivium.hook-trust.v2"
    );
    let migrated_verify = run(Some(&migrated_trust));
    assert!(
        migrated_verify.status.success(),
        "{}",
        String::from_utf8_lossy(&migrated_verify.stderr)
    );
    let archives: Vec<_> = fs::read_dir(root.path())
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".archive"))
        .collect();
    assert_eq!(archives.len(), 1);
    assert_eq!(
        fs::read(archives[0].path()).unwrap(),
        trust_document(key.public_key().as_ref()).as_bytes()
    );

    let legacy = root.path().join("legacy-db");
    drop(Database::open(DatabaseConfig::new(&legacy)).unwrap());
    let legacy_verify = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .arg("verify")
        .arg("--data-dir")
        .arg(&legacy)
        .output()
        .unwrap();
    assert!(legacy_verify.status.success());

    let replica = root.path().join("replica");
    let missing_replica = root.path().join("replica-missing-root");
    let fenced_v2_replica = root.path().join("replica-v2-fenced");
    let admin = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_cognivium-replica-admin"))
            .args(arguments)
            .output()
            .unwrap()
    };
    let missing = admin(&seed_arguments(&missing_replica, &backup));
    assert!(!missing.status.success());
    let mut fenced_v2 = seed_arguments(&fenced_v2_replica, &backup);
    fenced_v2.extend(["--hook-trust-file", planned_v2.to_str().unwrap()]);
    assert!(!admin(&fenced_v2).status.success());
    assert!(!fenced_v2_replica.exists());
    let mut with_trust = seed_arguments(&replica, &backup);
    with_trust.extend(["--hook-trust-file", trust.to_str().unwrap()]);
    let seeded = admin(&with_trust);
    assert!(
        seeded.status.success(),
        "{}",
        String::from_utf8_lossy(&seeded.stderr)
    );
    let seeded_receipt: serde_json::Value = serde_json::from_slice(&seeded.stdout).unwrap();
    assert_eq!(seeded_receipt["receipt"]["installed_head"], seed_head);
    let verify_arguments = ["verify", "--replica-root", replica.to_str().unwrap()];
    assert!(!admin(&verify_arguments).status.success());
    let mut wrong_verify = verify_arguments.to_vec();
    wrong_verify.extend(["--hook-trust-file", wrong.to_str().unwrap()]);
    let wrong_output = admin(&wrong_verify);
    assert!(!wrong_output.status.success());
    assert!(
        !String::from_utf8_lossy(&wrong_output.stderr)
            .contains(&STANDARD_NO_PAD.encode(key.public_key().as_ref()))
    );
    let mut valid_verify = verify_arguments.to_vec();
    valid_verify.extend(["--hook-trust-file", trust.to_str().unwrap()]);
    let verified = admin(&valid_verify);
    assert!(
        verified.status.success(),
        "{}",
        String::from_utf8_lossy(&verified.stderr)
    );
    let verified_receipt: serde_json::Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(verified_receipt["receipt"]["verified_head"], seed_head);

    let package_spool = data.join("replication");
    let target_text = target_head.to_string();
    let install_arguments = [
        "install",
        "--replica-root",
        replica.to_str().unwrap(),
        "--package-spool",
        package_spool.to_str().unwrap(),
        "--target-head",
        target_text.as_str(),
    ];
    assert!(!admin(&install_arguments).status.success());
    let still_seeded = admin(&valid_verify);
    assert!(still_seeded.status.success());
    let still_seeded: serde_json::Value = serde_json::from_slice(&still_seeded.stdout).unwrap();
    assert_eq!(still_seeded["receipt"]["verified_head"], seed_head);
    let mut valid_install = install_arguments.to_vec();
    valid_install.extend(["--hook-trust-file", trust.to_str().unwrap()]);
    let installed = admin(&valid_install);
    assert!(
        installed.status.success(),
        "{}",
        String::from_utf8_lossy(&installed.stderr)
    );
    let installed_receipt: serde_json::Value = serde_json::from_slice(&installed.stdout).unwrap();
    assert_eq!(installed_receipt["receipt"]["installed_head"], target_head);
    let verified = admin(&valid_verify);
    assert!(verified.status.success());
    let verified_receipt: serde_json::Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(verified_receipt["receipt"]["verified_head"], target_head);
}
