use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Digest, stream_io::DigestWriter};
use cognivium_policy::PolicySnapshot;
use serde_json::json;

use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;

fn policy_document(generation: u64, maximum: bool) -> String {
    let mut document = json!({
        "format": "cognivium.object-policy.v1",
        "tenant": "tenant-a",
        "generation": generation,
        "rules": [{
            "id": "manage",
            "effect": "allow",
            "actions": [crate::engine::object_policy::MANAGE_ACTION],
            "selector": {
                "subjects": ["admin-a"],
                "kinds": ["security_policy"]
            },
            "fields": {"all": true, "names": []}
        }]
    })
    .to_string();
    if maximum {
        document.extend(std::iter::repeat_n(
            ' ',
            cognivium_policy::MAXIMUM_POLICY_BYTES - document.len(),
        ));
    }
    document
}

fn request_digest(publication: &ObjectPolicyPublication) -> String {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(
            "cognivium.object-policy.publish.v1",
            "tenant-a",
            "admin-a",
            publication.expected_generation,
            publication.generation,
            &publication.digest,
            publication.identity_generation,
            &publication.context_digest,
            publication.bootstrap_authority,
            &publication.request_agent,
            &publication.request_purpose,
            &publication.request_workspace,
        ),
    )
    .unwrap();
    Digest::from_blake3_bytes(writer.finish().0).value
}

fn policy_record(
    generation: u64,
    expected: Option<u64>,
    sequence: u64,
    maximum: bool,
) -> IntegrationRecord {
    let document = policy_document(generation, maximum);
    let snapshot = PolicySnapshot::from_json(document.as_bytes()).unwrap();
    let publication = ObjectPolicyPublication {
        decode_owner: None,
        document,
        generation,
        expected_generation: expected,
        digest: Digest::from_blake3_bytes(snapshot.digest()),
        identity_generation: 7,
        context_digest: Digest::from_blake3_bytes([0x51; 32]),
        bootstrap_authority: expected.is_none(),
        request_agent: None,
        request_purpose: None,
        request_workspace: None,
    };
    let aggregate = format!("object-policy:{}", blake3::hash(b"tenant-a").to_hex());
    let committed_at = 1_000_i64 + i64::try_from(sequence).unwrap();
    IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: sequence,
        committed_at,
        tenant_id: "tenant-a".into(),
        idempotency_key: format!("encrypted-policy-{generation}"),
        request_digest: Some(request_digest(&publication)),
        hook_stamp: None,
        operation: IntegrationOperation::PublishObjectPolicy {
            publication: Box::new(publication),
        },
        audit: AuditEvent {
            id: format!("audit:encrypted-policy-{generation}"),
            tenant_id: "tenant-a".into(),
            action: "security.policy.publish".into(),
            subject: "admin-a".into(),
            object_ids: vec![aggregate.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq: sequence,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: format!("outbox:encrypted-policy-{generation}"),
            tenant_id: "tenant-a".into(),
            event_type: "security.policy.published".into(),
            aggregate_id: aggregate,
            commit_seq: sequence,
            created_at: committed_at,
            hook: None,
        }),
    }
}

fn encrypted_config(path: &std::path::Path) -> DatabaseConfig {
    DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    )
}

fn encrypted_runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

#[derive(Debug)]
struct CurrentIdentity;

impl QueryIdentityVerifier for CurrentIdentity {
    fn verify(&self, _deadline: Deadline) -> Result<()> {
        Ok(())
    }
}

fn planned_security_records() -> Vec<IntegrationRecord> {
    let root = tempfile::tempdir().unwrap();
    let database = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let principal = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "operator",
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
                "selector":{"subjects":["operator"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}
            },
            {
                "id":"writer",
                "effect":"allow",
                "actions":["resource.write"],
                "selector":{
                    "subjects":["writer-a"],
                    "kinds":["resource"],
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
            "encrypted-admission-policy",
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: None,
                deadline_ms: 30_000,
            },
        )
        .unwrap();

    let mut create = crate::engine::object_labels::tests::wire::atomic_fixture();
    let state = database.state.read().unwrap();
    let security = state
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    drop(state);
    let policy = database
        .load_current_object_policy("tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap()
        .unwrap();
    create.commit_seq = 2;
    create.audit.commit_seq = 2;
    create.outbox.as_mut().unwrap().commit_seq = 2;
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        security_outbox,
    } = &mut create.operation
    else {
        panic!("atomic fixture changed operation")
    };
    object.system_from = 2;
    application.value.object_commit = 2;
    application.value.commit_seq = 2;
    application.predecessor = security.predecessor();
    application.policy_generation = policy.generation();
    application.policy_digest = policy.digest();
    security_outbox.commit_seq = 2;
    crate::engine::object_labels::tests::atomic_create::try_commit_created(&database, create)
        .unwrap();

    let current = database
        .state
        .read()
        .unwrap()
        .resource
        .resources
        .get("r")
        .unwrap()
        .clone();
    let deadline = Deadline::after(Duration::from_secs(30));
    let context_digest = [0x51; 32];
    let verifier = CurrentIdentity;
    let identity = crate::engine::resources::AuthenticatedWriteIdentity {
        subject: "writer-a",
        policy_generation: 7,
        context_digest: &context_digest,
        purpose: Some("research"),
        workspace: Some("space-a"),
        object_security: None,
        verifier: &verifier,
        deadline,
    };
    let policy = database
        .load_current_object_policy("tenant-a", deadline)
        .unwrap()
        .unwrap();
    let authorization = database
        .authorize_existing_resource_write("tenant-a", &current, &policy, identity, None)
        .unwrap();
    let request = ResourceWriteRequest {
        id: Some("r".into()),
        payload: ResourcePayload::Resource {
            iri: "urn:encrypted-authorized-update".into(),
            types: vec!["updated".into()],
            scope: "test".into(),
        },
        attributes: current.attributes.clone(),
        expected_version: Some(1),
    };
    let digest = crate::engine::resources::authenticated_resource_request_digest(
        crate::engine::resources::AUTHENTICATED_RESOURCE_WRITE_DIGEST_DOMAIN,
        "tenant-a",
        identity.subject,
        identity.policy_generation,
        identity.context_digest,
        &request,
    )
    .unwrap();
    let object = ResourceObject {
        id: "r".into(),
        tenant_id: "tenant-a".into(),
        payload: request.payload,
        attributes: request.attributes,
        version: 2,
        system_from: 3,
        system_to: None,
        deleted: false,
    };
    let _guard = database.lock_commit().unwrap();
    database
        .commit_integration_with_resources(
            "tenant-a",
            "encrypted-authorized-update",
            IntegrationOperation::WriteAuthorizedResource {
                object,
                authorization: Box::new(authorization),
            },
            "resource.upsert",
            "resource.changed",
            "r",
            2,
            identity.subject,
            Some(digest),
            Some(deadline),
            None,
            None,
            None,
            Some(&verifier),
        )
        .unwrap();
    (1..=3)
        .map(|sequence| database.test_integration_record(sequence).unwrap())
        .collect()
}

#[test]
fn encrypted_policy_admission_persists_two_generations_and_authenticates_history_on_reopen() {
    let root = tempfile::tempdir().unwrap();
    let config = encrypted_config(root.path());
    let runtime = encrypted_runtime();
    {
        let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
        let response = database
            .runtime
            .test_commit_security_transaction(policy_record(1, None, 1, false))
            .unwrap();
        assert_eq!(response.commit_seq, 1);
        assert_eq!(database.runtime.heads().unwrap(), (1, 1, 1));
        database.ready().unwrap();
    }
    {
        let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
        let response = database
            .runtime
            .test_commit_security_transaction(policy_record(2, Some(1), 2, false))
            .unwrap();
        assert_eq!(response.commit_seq, 2);
        assert_eq!(database.runtime.heads().unwrap(), (2, 2, 2));
    }
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 2);
    let record = reopened.runtime.test_integration_record(2).unwrap();
    let IntegrationOperation::PublishObjectPolicy { publication } = record.operation else {
        panic!("encrypted policy record changed operation")
    };
    assert_eq!(publication.generation, 2);
}

#[test]
fn encrypted_policy_recovery_limit_rejects_before_wal_and_same_owner_retries() {
    let root = tempfile::tempdir().unwrap();
    let oversized = policy_record(1, None, 1, true);
    let durable = DurableRecord::Integration(Box::new(oversized.clone()));
    let encoded = crate::engine::wal::validate_record_size(&durable).unwrap();
    let decoder = crate::security_wire::record_decoder_shape(&durable, encoded)
        .unwrap()
        .unwrap();
    let required =
        cognivium_wal::WalRecoveryMemory::adapter_recovery_bytes(encoded, decoder).unwrap();
    let mut config = encrypted_config(root.path());
    assert!(required > config.wal.max_manifest_bytes);
    config.wal.recovery_memory_hard_bytes = required - 1;
    let runtime = encrypted_runtime();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert!(matches!(
        database.runtime.test_commit_security_transaction(oversized),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_RECOVERY_LIMIT"
    ));
    assert_eq!(database.runtime.heads().unwrap(), (0, 0, 0));
    database.ready().unwrap();

    let response = database
        .runtime
        .test_commit_security_transaction(policy_record(1, None, 1, false))
        .unwrap();
    assert_eq!(response.commit_seq, 1);
    assert_eq!(database.runtime.heads().unwrap(), (1, 1, 1));
    drop(database);
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
}

#[test]
fn encrypted_authorized_resource_write_consumes_prepared_admission_and_reopens() {
    let records = planned_security_records();
    assert!(matches!(
        records[2].operation,
        IntegrationOperation::WriteAuthorizedResource { .. }
    ));
    let root = tempfile::tempdir().unwrap();
    let config = encrypted_config(root.path());
    let runtime = encrypted_runtime();
    {
        let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
        for (index, record) in records.into_iter().enumerate() {
            let response = database.runtime.test_commit_integration(record).unwrap();
            assert_eq!(response.commit_seq, u64::try_from(index).unwrap() + 1);
        }
        assert_eq!(database.runtime.heads().unwrap(), (3, 3, 3));
        database.ready().unwrap();
    }
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 3);
    let record = reopened.runtime.test_integration_record(3).unwrap();
    assert!(matches!(
        record.operation,
        IntegrationOperation::WriteAuthorizedResource { .. }
    ));
}
