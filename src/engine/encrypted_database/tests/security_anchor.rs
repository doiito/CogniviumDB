use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::test_tempdir as tempfile;
use serde_json::json;

#[path = "security_anchor/activation.rs"]
mod activation;
#[path = "security_anchor/boundaries.rs"]
mod boundaries;
#[path = "security_anchor/control.rs"]
mod control;

const AUTHORITY: &str = "independent-encrypted-security-authority-sensitive-marker";

fn scope() -> ObjectPolicyRequestScope<'static> {
    ObjectPolicyRequestScope {
        agent: Some("host-adapter"),
        purpose: Some("administration"),
        workspace: None,
    }
}
fn principal(tenant: &str, subject: &str, bootstrap: bool) -> ObjectPolicyPrincipal {
    if bootstrap {
        ObjectPolicyPrincipal::bootstrap(tenant, subject, 7, [0x51; 32], scope()).unwrap()
    } else {
        ObjectPolicyPrincipal::authenticated(tenant, subject, 7, [0x51; 32], scope()).unwrap()
    }
}
fn admin() -> ObjectPolicyPrincipal {
    principal("tenant-a", "admin-a", false)
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host(AUTHORITY).unwrap()
}
fn config(path: &Path) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(path);
    config.encryption =
        Some(DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap());
    config
}
fn runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}
fn request(generation: u64, administrator: &str) -> ObjectPolicyPublishRequest {
    ObjectPolicyPublishRequest {
        document: json!({
            "format":"cognivium.object-policy.v1", "tenant":"tenant-a", "generation":generation,
            "rules":[{"id":"manage", "effect":"allow", "actions":[object_policy::MANAGE_ACTION],
                "selector":{"subjects":[administrator], "kinds":["security_policy"], "purposes":["administration"]},
                "fields":{"all":true,"names":[]}}]
        }).to_string(),
        expected_generation: (generation > 1).then_some(generation - 1),
        deadline_ms: 30_000,
    }
}
fn seed(db: &EncryptedDatabase) {
    db.publish_object_policy(
        &principal("tenant-a", "admin-a", true),
        "policy-1",
        &request(1, "admin-a"),
    )
    .unwrap();
}
fn state(db: &EncryptedDatabase, subject: &str) -> ObjectSecurityState {
    db.current_object_policy(&principal("tenant-a", subject, false), 30_000)
        .unwrap()
        .security_state(db)
        .unwrap()
}
fn bind(db: &EncryptedDatabase) -> ObjectSecurityAnchorRegistration {
    db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000)
        .unwrap()
}
fn assert_encrypted_tree(root: &Path) {
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else if entry.file_type().unwrap().is_file() {
                let bytes = std::fs::read(entry.path()).unwrap();
                assert!(
                    !bytes
                        .windows(AUTHORITY.len())
                        .any(|part| part == AUTHORITY.as_bytes()),
                    "plaintext anchor in {:?}",
                    entry.path()
                );
            }
        }
    }
}

#[test]
fn encrypted_binding_is_staged_audited_exactly_replayable_and_fences_old_lease() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("independent-source-sentinel");
    std::fs::write(&source, b"external-source-unchanged").unwrap();
    let db = EncryptedDatabase::open(config(&root.path().join("db")), runtime()).unwrap();
    seed(&db);
    let old = db.current_object_policy(&admin(), 30_000).unwrap();
    let before = old.security_state(&db).unwrap();
    let result = bind(&db);
    assert_eq!(
        result.activation,
        ObjectSecurityAnchorActivation::DurableStaged
    );
    assert_eq!((result.result.version, result.result.commit_seq), (1, 2));
    assert!(!result.result.idempotent_replay);
    assert!(old.security_state(&db).is_err());
    let after = state(&db, "admin-a");
    assert_eq!((after.generation(), after.commit_seq()), (2, 2));
    assert_eq!(after.labels_root(), before.labels_root());
    assert_ne!(after.digest(), before.digest());
    let record = db.runtime.test_integration_record(2).unwrap();
    assert_eq!(
        (
            record.format_version,
            record.audit.action.as_str(),
            record.audit.subject.as_str()
        ),
        (1, "security.anchor.bind", "admin-a")
    );
    assert_eq!(
        record.outbox.as_ref().unwrap().event_type,
        "security.anchor.bound"
    );
    let IntegrationOperation::BindObjectSecurityAnchor { binding } = &record.operation else {
        panic!("binding")
    };
    assert_eq!(binding.authority, AUTHORITY);
    assert_eq!(binding.predecessor, before.predecessor());
    assert_eq!(
        (binding.identity_generation, binding.policy_generation),
        (7, 1)
    );
    assert_eq!(
        binding.context_digest,
        Digest::from_blake3_bytes([0x51; 32])
    );
    assert_eq!(binding.request_agent.as_deref(), Some("host-adapter"));
    assert_eq!(binding.request_purpose.as_deref(), Some("administration"));
    assert_eq!(binding.request_workspace, None);
    let replay = bind(&db);
    assert!(replay.result.idempotent_replay);
    assert_eq!(
        (replay.result.id.as_str(), replay.result.commit_seq),
        (result.result.id.as_str(), 2)
    );
    assert_eq!(db.runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(state(&db, "admin-a"), after);
    assert_eq!(std::fs::read(source).unwrap(), b"external-source-unchanged");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 2);
    assert_encrypted_tree(&root.path().join("db"));
}

#[test]
fn encrypted_binding_current_authorization_precedes_replay_and_preserves_linked_policy() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let rt = runtime();
    let db = EncryptedDatabase::open(cfg.clone(), rt.clone()).unwrap();
    seed(&db);
    bind(&db);
    let bound = state(&db, "admin-a");
    db.publish_object_policy(&admin(), "policy-2", &request(2, "admin-b"))
        .unwrap();
    let record = db.runtime.test_integration_record(3).unwrap();
    let IntegrationOperation::PublishLinkedObjectPolicy { publication } = record.operation else {
        panic!("linked policy required")
    };
    assert_eq!(publication.predecessor, bound.predecessor());
    assert_eq!(publication.policy.generation, 2);
    let new_state = state(&db, "admin-b");
    assert_eq!(new_state.labels_root(), bound.labels_root());
    assert!(matches!(
        db.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.bind_object_security_anchor(
            &principal("tenant-a", "admin-a", true),
            &authority(),
            "binding-1",
            30_000
        ),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.bind_object_security_anchor(
            &principal("tenant-a", "admin-b", false),
            &authority(),
            "other-binding",
            30_000
        ),
        Err(Error::Conflict(_))
    ));
    assert_eq!(db.commit_seq().unwrap(), 3);
    drop(db);
    let reopened = EncryptedDatabase::open(cfg, rt).unwrap();
    assert_eq!(state(&reopened, "admin-b"), new_state);
    assert!(matches!(
        reopened.bind_object_security_anchor(&admin(), &authority(), "binding-1", 30_000),
        Err(Error::Forbidden)
    ));
    assert_eq!(reopened.commit_seq().unwrap(), 3);
}

#[test]
fn encrypted_binding_survives_wal_checkpoint_and_old_and_current_backups() {
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let cfg = config(&root.path().join("db"));
        let rt = runtime();
        let db = EncryptedDatabase::open(cfg.clone(), rt.clone()).unwrap();
        seed(&db);
        let old = root.path().join("before-bind");
        db.backup(&old).unwrap();
        bind(&db);
        let expected = state(&db, "admin-a");
        if checkpoint {
            db.checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: Deadline::after(Duration::from_secs(30)),
                },
                &AtomicBool::new(false),
            )
            .unwrap();
        }
        let latest = root.path().join("after-bind");
        db.backup(&latest).unwrap();
        assert_encrypted_tree(&cfg.data_dir);
        drop(db);
        let latest_restored = root.path().join("after-bind-restored");
        EncryptedDatabase::restore(&latest, config(&latest_restored), rt.clone()).unwrap();
        for path in [&cfg.data_dir, &latest_restored] {
            let reopened = EncryptedDatabase::open(config(path), rt.clone()).unwrap();
            assert_eq!(state(&reopened, "admin-a"), expected);
            assert!(bind(&reopened).result.idempotent_replay);
            assert!(
                reopened
                    .bind_object_security_anchor(
                        &admin(),
                        &ObjectSecurityAnchorAuthority::trusted_host("other-control").unwrap(),
                        "different-key",
                        30_000
                    )
                    .is_err()
            );
            assert_eq!(reopened.commit_seq().unwrap(), 2);
        }
        let old_restored = root.path().join("before-bind-restored");
        EncryptedDatabase::restore(&old, config(&old_restored), rt.clone()).unwrap();
        let old = EncryptedDatabase::open(config(&old_restored), rt.clone()).unwrap();
        assert_eq!(old.commit_seq().unwrap(), 1);
        assert!(!bind(&old).result.idempotent_replay);
    }
}
