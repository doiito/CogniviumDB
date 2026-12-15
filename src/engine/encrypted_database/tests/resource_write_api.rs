use crate::engine::test_tempdir as tempfile;
use std::collections::BTreeSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use cognivium_hook_ir::{Action, Clause, Field, ResourceListField, Stage, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;

#[cfg(feature = "fault-injection")]
use crate::engine::{HookCommitFaultPoint, HookedResourceCommitFaultController};
#[cfg(feature = "fault-injection")]
use cognivium_testkit::fault::FaultAction;

use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::policy_rule_api_tests::signed_rule_request;
use super::*;

#[path = "resource_write_api/rotation.rs"]
mod rotation;

#[path = "resource_write_api/ownership.rs"]
mod ownership;

fn encrypted_config(path: &std::path::Path) -> DatabaseConfig {
    encrypted_config_with_roots(path, TrustedKeys::default())
}

fn encrypted_config_with_roots(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn encrypted_runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

fn publish_policy(database: &EncryptedDatabase) {
    assert_eq!(publish_policy_record(database).commit_seq, 1);
}

pub(super) fn publish_policy_record(database: &EncryptedDatabase) -> ManagedWriteResponse {
    publish_policy_record_for_kinds(database, &["resource"])
}

pub(super) fn publish_policy_record_for_kinds(
    database: &EncryptedDatabase,
    kinds: &[&str],
) -> ManagedWriteResponse {
    let principal = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let document = json!({
        "format":"cognivium.object-policy.v1",
        "tenant":"tenant-a",
        "generation":1,
        "rules":[
            {
                "id":"manage",
                "effect":"allow",
                "actions":[crate::engine::object_policy::MANAGE_ACTION],
                "selector":{"subjects":["admin-a"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}
            },
            {
                "id":"writer",
                "effect":"allow",
                "actions":["resource.write"],
                "selector":{
                    "subjects":["writer-a"],
                    "kinds":kinds,
                    "workspaces":["space-a"],
                    "purposes":["research"]
                },
                "fields":{"all":true,"names":[]}
            }
        ],
        "create_defaults":{
            "classification":"internal",
            "source":"tenant-config",
            "labels":{"review":"pending"}
        }
    })
    .to_string();
    database
        .publish_object_policy(
            &principal,
            "resource-policy-1",
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: None,
                deadline_ms: 30_000,
            },
        )
        .unwrap()
}

fn grant(source: &str) -> QueryIdentityGrant {
    QueryIdentityGrant {
        capabilities: BTreeSet::from(["resource.write".to_owned()]),
        agent: Some("agent-a".into()),
        purpose: Some("research".into()),
        workspace: Some("space-a".into()),
        sources: Some(BTreeSet::from([source.to_owned()])),
        classifications: Some(BTreeSet::from(["internal".to_owned()])),
        targets: None,
        expires_at: Deadline::after(Duration::from_secs(30)),
    }
}

pub(super) fn capability(
    database: &EncryptedDatabase,
    authority: &Arc<QueryIdentityAuthority>,
) -> EncryptedResourceWriteCapability {
    let principal = authority
        .issue(
            "tenant-a",
            "writer-a",
            11,
            [0x61; 32],
            grant("tenant-config"),
        )
        .unwrap();
    database.resource_write_capability(principal).unwrap()
}

fn create_request(iri: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some("r".into()),
        payload: ResourcePayload::Resource {
            iri: iri.into(),
            types: vec!["note".into()],
            scope: "test".into(),
        },
        attributes: Default::default(),
        expected_version: None,
    }
}

#[derive(Debug)]
struct ToggleIdentity {
    current: AtomicBool,
}

impl QueryIdentityVerifier for ToggleIdentity {
    fn verify(&self, _deadline: Deadline) -> Result<()> {
        if self.current.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::Forbidden)
        }
    }
}

#[test]
fn encrypted_resource_capability_creates_updates_deletes_replays_and_reopens() {
    let root = tempfile::tempdir().unwrap();
    let config = encrypted_config(root.path());
    let runtime = encrypted_runtime();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    publish_policy(&database);
    let authority = QueryIdentityAuthority::trusted_host();
    let writer = capability(&database, &authority);

    let create = create_request("urn:r:1");
    let created = writer
        .upsert(&database, "resource-create", &create)
        .unwrap();
    assert_eq!(
        (created.id.as_str(), created.version, created.commit_seq),
        ("r", 1, 2)
    );
    let replay = writer
        .upsert(&database, "resource-create", &create)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 2);
    let mut different = create.clone();
    different.payload = ResourcePayload::Resource {
        iri: "urn:r:different".into(),
        types: vec!["note".into()],
        scope: "test".into(),
    };
    assert!(matches!(
        writer.upsert(&database, "resource-create", &different),
        Err(Error::Conflict(_))
    ));

    let updated = writer
        .upsert(
            &database,
            "resource-update",
            &ResourceWriteRequest {
                id: Some("r".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:r:2".into(),
                    types: vec!["note".into(), "updated".into()],
                    scope: "test".into(),
                },
                attributes: Default::default(),
                expected_version: Some(1),
            },
        )
        .unwrap();
    assert_eq!((updated.version, updated.commit_seq), (2, 3));
    assert!(matches!(
        writer.upsert(
            &database,
            "resource-stale",
            &ResourceWriteRequest {
                id: Some("r".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:r:stale".into(),
                    types: vec!["note".into()],
                    scope: "test".into(),
                },
                attributes: Default::default(),
                expected_version: Some(1),
            }
        ),
        Err(Error::Conflict(_))
    ));
    let deleted = writer
        .delete(
            &database,
            "r",
            "resource-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "expired".into(),
            },
        )
        .unwrap();
    assert_eq!((deleted.version, deleted.commit_seq), (3, 4));

    assert!(authority.invalidate());
    assert!(matches!(
        writer.delete(
            &database,
            "r",
            "resource-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "expired".into(),
            }
        ),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 4);
    assert!(authority.recover());
    let reopen_witness = capability(&database, &authority);
    assert!(
        reopen_witness
            .delete(
                &database,
                "r",
                "resource-delete",
                &DeleteRequest {
                    expected_version: 2,
                    reason: "expired".into(),
                },
            )
            .unwrap()
            .idempotent_replay
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    reopened.ready().unwrap();
    assert!(matches!(
        reopen_witness.delete(
            &reopened,
            "r",
            "resource-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "expired".into(),
            }
        ),
        Err(Error::CodedConflict { ref code, .. })
            if code == "ENCRYPTED_RESOURCE_CAPABILITY_DATABASE_MISMATCH"
    ));
    let reopened_writer = capability(&reopened, &authority);
    assert!(
        reopened_writer
            .delete(
                &reopened,
                "r",
                "resource-delete",
                &DeleteRequest {
                    expected_version: 2,
                    reason: "expired".into(),
                },
            )
            .unwrap()
            .idempotent_replay
    );
    let create_record = reopened.runtime.test_integration_record(2).unwrap();
    assert!(matches!(
        create_record.operation,
        IntegrationOperation::CreateLabeledResource { .. }
    ));
    let delete_record = reopened.runtime.test_integration_record(4).unwrap();
    assert!(matches!(
        delete_record.operation,
        IntegrationOperation::WriteAuthorizedResource { .. }
    ));
}

#[test]
fn encrypted_resource_capability_rejects_grant_and_owner_mismatch_without_committing() {
    let root = tempfile::tempdir().unwrap();
    let database =
        EncryptedDatabase::open(encrypted_config(root.path()), encrypted_runtime()).unwrap();
    publish_policy(&database);
    let authority = QueryIdentityAuthority::trusted_host();
    let denied_principal = authority
        .issue(
            "tenant-a",
            "writer-a",
            11,
            [0x62; 32],
            QueryIdentityGrant {
                capabilities: BTreeSet::from(["resource.read".to_owned()]),
                ..grant("tenant-config")
            },
        )
        .unwrap();
    assert!(matches!(
        database.resource_write_capability(denied_principal),
        Err(Error::Forbidden)
    ));

    let wrong_source = database
        .resource_write_capability(
            authority
                .issue(
                    "tenant-a",
                    "writer-a",
                    11,
                    [0x63; 32],
                    grant("other-source"),
                )
                .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        wrong_source.upsert(&database, "wrong-source", &create_request("urn:denied")),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 1);

    let other_root = tempfile::tempdir().unwrap();
    let other =
        EncryptedDatabase::open(encrypted_config(other_root.path()), encrypted_runtime()).unwrap();
    let writer = capability(&database, &authority);
    assert!(matches!(
        writer.upsert(&other, "wrong-owner", &create_request("urn:other")),
        Err(Error::CodedConflict { ref code, .. })
            if code == "ENCRYPTED_RESOURCE_CAPABILITY_DATABASE_MISMATCH"
    ));
    assert_eq!(other.commit_seq().unwrap(), 0);
}

#[test]
fn encrypted_resource_replay_reauthorizes_before_digest_comparison() {
    let root = tempfile::tempdir().unwrap();
    let database =
        EncryptedDatabase::open(encrypted_config(root.path()), encrypted_runtime()).unwrap();
    publish_policy(&database);
    let authority = QueryIdentityAuthority::trusted_host();
    let writer = capability(&database, &authority);
    let request = create_request("urn:reauthorize");
    assert_eq!(
        writer
            .upsert(&database, "reauthorize-create", &request)
            .unwrap()
            .commit_seq,
        2
    );

    let administrator = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    database
        .publish_object_policy(
            &administrator,
            "resource-policy-revoke-writer",
            &ObjectPolicyPublishRequest {
                document: json!({
                    "format":"cognivium.object-policy.v1",
                    "tenant":"tenant-a",
                    "generation":2,
                    "rules":[{
                        "id":"manage",
                        "effect":"allow",
                        "actions":[crate::engine::object_policy::MANAGE_ACTION],
                        "selector":{"subjects":["admin-a"],"kinds":["security_policy"]},
                        "fields":{"all":true,"names":[]}
                    }]
                })
                .to_string(),
                expected_generation: Some(1),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert!(matches!(
        writer.upsert(&database, "reauthorize-create", &request),
        Err(Error::Forbidden)
    ));
    let mut different = request;
    different.payload = ResourcePayload::Resource {
        iri: "urn:reauthorize:different".into(),
        types: vec!["note".into()],
        scope: "test".into(),
    };
    assert!(matches!(
        writer.upsert(&database, "reauthorize-create", &different),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 3);
}

#[test]
fn encrypted_resource_api_applies_gate_trigger_and_event_in_one_commit() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[93; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let database = EncryptedDatabase::open(
        encrypted_config_with_roots(root.path(), roots),
        encrypted_runtime(),
    )
    .unwrap();
    publish_policy(&database);
    let administrator = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    database
        .publish_hook_rule(
            &administrator,
            "resource-gate",
            &signed_rule_request(
                &signing_key,
                Stage::ResourceWrite,
                vec![Clause {
                    field: Field::ResourceKind,
                    equals: "resource".into(),
                }],
                Action::CanonicalizeResourceList {
                    field: ResourceListField::Types,
                },
            ),
        )
        .unwrap();
    database
        .publish_hook_rule(
            &administrator,
            "resource-trigger",
            &signed_rule_request(
                &signing_key,
                Stage::ResourceTrigger,
                vec![Clause {
                    field: Field::ResourceKind,
                    equals: "resource".into(),
                }],
                Action::TagAudit {
                    tag: "encrypted-resource-trigger".into(),
                },
            ),
        )
        .unwrap();
    database
        .publish_hook_rule(
            &administrator,
            "resource-event",
            &signed_rule_request(
                &signing_key,
                Stage::Event,
                vec![Clause {
                    field: Field::EventType,
                    equals: "resource.changed".into(),
                }],
                Action::RouteOutbox {
                    route: "encrypted-resource-route".into(),
                },
            ),
        )
        .unwrap();
    let writer = capability(&database, &QueryIdentityAuthority::trusted_host());
    let mut request = create_request("urn:hooked");
    let ResourcePayload::Resource { types, .. } = &mut request.payload else {
        unreachable!()
    };
    *types = vec!["z".into(), "a".into(), "z".into()];
    let receipt = writer
        .upsert_with_receipt(&database, "hooked-resource-create", &request)
        .unwrap();
    let committed = receipt.response();
    assert_eq!(committed.commit_seq, 5);
    assert!(!committed.idempotent_replay);
    assert_eq!(receipt.format_version(), 6);
    assert_eq!(receipt.resource_write_stamp().unwrap().generation, 1);
    assert_eq!(receipt.audit().action, "resource.create_labeled");
    assert_eq!(
        receipt
            .audit()
            .hook
            .as_ref()
            .and_then(|hook| hook.tag.as_deref()),
        Some("encrypted-resource-trigger")
    );
    assert_eq!(
        receipt
            .outbox()
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-resource-route")
    );
    assert_eq!(
        receipt.original_list().unwrap().original_values.as_slice(),
        ["z", "a", "z"]
    );
    let ResourcePayload::Resource { types, .. } = &receipt.resource().payload else {
        panic!("expected receipt Resource payload")
    };
    assert_eq!(types, &["a", "z"]);
    let replay_receipt = writer
        .upsert_with_receipt(&database, "hooked-resource-create", &request)
        .unwrap();
    assert!(replay_receipt.response().idempotent_replay);
    assert_eq!(replay_receipt.response().commit_seq, committed.commit_seq);
    let record = database
        .runtime
        .test_integration_record(committed.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 6);
    assert!(record.hook_stamp.is_some());
    assert_eq!(
        record
            .audit
            .hook
            .as_ref()
            .and_then(|hook| hook.tag.as_deref()),
        Some("encrypted-resource-trigger")
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-resource-route")
    );
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        ..
    } = record.operation
    else {
        panic!("expected atomic creation")
    };
    let ResourcePayload::Resource { types, .. } = object.payload else {
        panic!("expected Resource payload")
    };
    assert_eq!(types, ["a", "z"]);
    assert!(application.resource_list_transformation.is_some());
}

#[test]
fn encrypted_resource_gate_derives_implicit_id_and_live_identity_failure_is_terminal() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[95; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let database = EncryptedDatabase::open(
        encrypted_config_with_roots(root.path(), roots),
        encrypted_runtime(),
    )
    .unwrap();
    publish_policy(&database);
    let administrator = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    database
        .publish_hook_rule(
            &administrator,
            "resource-derived-id",
            &signed_rule_request(
                &signing_key,
                Stage::ResourceWrite,
                vec![Clause {
                    field: Field::ResourceKind,
                    equals: "resource".into(),
                }],
                Action::DeriveResourceId {
                    prefix: "derived-".into(),
                },
            ),
        )
        .unwrap();

    let verifier = Arc::new(ToggleIdentity {
        current: AtomicBool::new(true),
    });
    let authority = QueryIdentityAuthority::with_verifier(verifier.clone());
    let writer = capability(&database, &authority);
    let mut request = create_request("urn:derived");
    request.id = None;
    verifier.current.store(false, Ordering::Release);
    assert!(matches!(
        writer.upsert(&database, "derived-create", &request),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 2);
    verifier.current.store(true, Ordering::Release);
    assert!(authority.recover());
    assert!(matches!(
        writer.upsert(&database, "derived-create", &request),
        Err(Error::Forbidden)
    ));

    let fresh = capability(&database, &authority);
    let committed = fresh.upsert(&database, "derived-create", &request).unwrap();
    assert!(committed.id.starts_with("derived-"));
    assert_eq!(committed.commit_seq, 3);
    assert!(
        fresh
            .upsert(&database, "derived-create", &request)
            .unwrap()
            .idempotent_replay
    );
    let record = database.runtime.test_integration_record(3).unwrap();
    let IntegrationOperation::CreateLabeledResource { application, .. } = record.operation else {
        panic!("expected atomic creation")
    };
    assert!(application.request_id_implicit);
}

#[cfg(feature = "fault-injection")]
#[test]
fn encrypted_resource_public_api_preserves_prewal_retry_and_postwal_reopen() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[94; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let runtime = encrypted_runtime();
    for point in [
        HookCommitFaultPoint::BeforeWal,
        HookCommitFaultPoint::AfterWal,
        HookCommitFaultPoint::AfterState,
    ] {
        let path = root.path().join(format!("resource-{point:?}"));
        let controller = HookedResourceCommitFaultController::default();
        controller.arm(point, 1, FaultAction::Error).unwrap();
        let mut config = encrypted_config_with_roots(&path, roots.clone());
        config.hooked_resource_commit_faults = Some(controller.clone());
        let database = EncryptedDatabase::open(config, runtime.clone()).unwrap();
        publish_policy(&database);
        let administrator = ObjectPolicyPrincipal::authenticated(
            "tenant-a",
            "admin-a",
            7,
            [0x51; 32],
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
        )
        .unwrap();
        database
            .publish_hook_rule(
                &administrator,
                "fault-resource-gate",
                &signed_rule_request(
                    &signing_key,
                    Stage::ResourceWrite,
                    vec![Clause {
                        field: Field::ResourceKind,
                        equals: "resource".into(),
                    }],
                    Action::CanonicalizeResourceList {
                        field: ResourceListField::Types,
                    },
                ),
            )
            .unwrap();
        let authority = QueryIdentityAuthority::trusted_host();
        let writer = capability(&database, &authority);
        let request = create_request("urn:fault");
        let error = writer
            .upsert(&database, "fault-resource-create", &request)
            .unwrap_err();
        assert!(matches!(
            error,
            Error::RecoveryRequired { ref code, .. }
                if code == "ENCRYPTED_HOOKED_RESOURCE_COMMIT_FAULT"
        ));
        assert!(controller.was_triggered());
        if point == HookCommitFaultPoint::BeforeWal {
            assert_eq!(database.commit_seq().unwrap(), 2);
            assert_eq!(
                writer
                    .upsert(&database, "fault-resource-create", &request)
                    .unwrap()
                    .commit_seq,
                3
            );
        } else {
            assert!(matches!(
                database.commit_seq(),
                Err(Error::RecoveryRequired { ref code, .. })
                    if code == "ENCRYPTED_COMMIT_FENCED"
            ));
        }
        drop(database);

        let reopened = EncryptedDatabase::open(
            encrypted_config_with_roots(&path, roots.clone()),
            runtime.clone(),
        )
        .unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 3, "{point:?}");
        let reopened_writer = capability(&reopened, &authority);
        assert!(
            reopened_writer
                .upsert(&reopened, "fault-resource-create", &request)
                .unwrap()
                .idempotent_replay,
            "{point:?}"
        );
    }
}
