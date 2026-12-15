//! Encrypted WAL/Storage/State process probe using only product APIs.

use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::Duration};

use cognivium_common::Deadline;
use cognivium_hook_ir::{RuleStamp, Stage};
use cogniviumdb::engine::{
    HookCommitFaultPoint, HookRuleCommitFaultController, HookedResourceCommitFaultController,
    QueryIdentityAuthority, QueryIdentityGrant,
};
use cogniviumdb::model::{ObjectPolicyPublishRequest, ResourcePayload, ResourceWriteRequest};
use cogniviumdb::{
    DatabaseConfig, DatabaseEncryptionConfig, DatabaseRuntime, EncryptedDatabase, GeneratedDataKey,
    KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use zeroize::Zeroizing;

use super::{
    ProbeAction, RotationFixture, arm, business_policy_document, policy_request, principal,
    verify_rule,
};

const DATABASE_ID: [u8; 16] = [0xc2; 16];
const SECURITY_DOMAIN: [u8; 16] = [0xa3; 16];
const KEY_ID: &str = "kms://encrypted-hook-process-probe";
const KEY_DERIVATION_DOMAIN: &[u8] = b"cognivium-encrypted-hook-process-probe-key-v1\0";
const KEY_DERIVATION_SECRET: &[u8] = b"feature-only-process-probe-secret-not-production-kms";

#[derive(Debug, Default)]
struct ProcessKeyProvider;

impl KeyProvider for ProcessKeyProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        let mut token = [0_u8; 32];
        token[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        token[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        GeneratedDataKey::new(
            KEY_ID.into(),
            token.to_vec(),
            Zeroizing::new(derive_key(context, &token)),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if expected_key_id != KEY_ID || wrapped_key.len() != 32 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new(derive_key(context, wrapped_key)))
    }
}

fn derive_key(context: &[u8; KMS_CONTEXT_BYTES], token: &[u8]) -> [u8; 32] {
    let mut key = blake3::Hasher::new();
    key.update(KEY_DERIVATION_DOMAIN);
    key.update(KEY_DERIVATION_SECRET);
    key.update(context);
    key.update(token);
    *key.finalize().as_bytes()
}

pub(super) fn rule_seed(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, None, None)?;
    database.publish_object_policy(
        &principal(true),
        "encrypted-hook-rule-policy",
        &policy_request(),
    )?;
    require_head(&database, 1, "encrypted Rule seed")
}

pub(super) fn rule_fault(
    directory: PathBuf,
    fixture_path: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point = parse_point(point)?;
    let controller = HookRuleCommitFaultController::default();
    arm(&controller, point, action, marker)?;
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, Some(controller), None)?;
    database.publish_hook_rule_with_receipt(
        &principal(false),
        "encrypted-hook-rule-generation-one",
        &fixture.old_rule,
    )?;
    Err("encrypted Hook Rule commit fault did not trigger".into())
}

pub(super) fn rule_verify(
    directory: PathBuf,
    fixture_path: PathBuf,
    expected_recovered_head: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    if !matches!(expected_recovered_head, 1 | 2) {
        return Err("encrypted Rule verifier expected head must be one or two".into());
    }
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, None, None)?;
    database.ready()?;
    require_head(
        &database,
        expected_recovered_head,
        "encrypted Rule recovery",
    )?;
    let receipt = database.publish_hook_rule_with_receipt(
        &principal(false),
        "encrypted-hook-rule-generation-one",
        &fixture.old_rule,
    )?;
    let expected = verify_rule(
        &fixture.roots,
        &fixture.old_rule,
        "key-old",
        Stage::ResourceWrite,
        1,
    )?;
    if receipt.response().commit_seq != 2
        || receipt.response().version != 1
        || receipt.response().idempotent_replay != (expected_recovered_head == 2)
        || receipt.stamp()
            != (RuleStamp {
                generation: expected.generation(),
                digest: *expected.digest(),
            })
        || receipt.audit().action != "security.hook.publish"
        || receipt.audit().commit_seq != 2
        || receipt.outbox().event_type != "security.hook.changed"
        || receipt.outbox().commit_seq != 2
    {
        return Err("encrypted Hook Rule recovery receipt is inconsistent".into());
    }
    let next = database.publish_hook_rule_with_receipt(
        &principal(false),
        "encrypted-hook-rule-generation-two",
        &fixture.retired_rule,
    )?;
    if next.response().commit_seq != 3
        || next.response().version != 2
        || next.response().idempotent_replay
    {
        return Err("encrypted Hook Rule recovery did not advance generation two".into());
    }
    if database
        .publish_hook_rule(
            &principal(false),
            "encrypted-hook-rule-wrong-authority",
            &fixture.next_rule,
        )
        .is_ok()
    {
        return Err("encrypted Hook Rule recovery accepted the inactive signer".into());
    }
    database.ready()?;
    require_head(&database, 3, "encrypted Rule final")?;
    println!("ENCRYPTED_HOOK_RULE_RECOVERY recovered={expected_recovered_head} final=3");
    Ok(())
}

pub(super) fn business_seed(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, None, None)?;
    database.publish_object_policy(
        &principal(true),
        "encrypted-hook-business-policy",
        &ObjectPolicyPublishRequest {
            document: business_policy_document(),
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )?;
    let admin = principal(false);
    database.publish_hook_rule(
        &admin,
        "encrypted-hook-business-gate",
        &fixture.resource_gate_rule,
    )?;
    database.publish_hook_rule(
        &admin,
        "encrypted-hook-business-trigger",
        &fixture.trigger_rule,
    )?;
    database.publish_hook_rule(&admin, "encrypted-hook-business-event", &fixture.event_rule)?;
    database.ready()?;
    require_head(&database, 4, "encrypted business seed")
}

pub(super) fn business_fault(
    directory: PathBuf,
    fixture_path: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point = parse_point(point)?;
    let controller = HookedResourceCommitFaultController::default();
    arm(&controller, point, action, marker)?;
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, None, Some(controller))?;
    let authority = QueryIdentityAuthority::trusted_host();
    let writer = writer(&database, &authority)?;
    writer.upsert_with_receipt(
        &database,
        "encrypted-hook-business-idempotency-marker",
        &business_request(),
    )?;
    Err("encrypted Hooked Resource commit fault did not trigger".into())
}

pub(super) fn business_verify(
    directory: PathBuf,
    fixture_path: PathBuf,
    expected_recovered_head: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    if !matches!(expected_recovered_head, 4 | 5) {
        return Err("encrypted business verifier expected head must be four or five".into());
    }
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = open(&directory, &fixture, None, None)?;
    database.ready()?;
    require_head(
        &database,
        expected_recovered_head,
        "encrypted business recovery",
    )?;
    let authority = QueryIdentityAuthority::trusted_host();
    let writer = writer(&database, &authority)?;
    let request = business_request();
    let receipt = writer.upsert_with_receipt(
        &database,
        "encrypted-hook-business-idempotency-marker",
        &request,
    )?;
    let response = receipt.response();
    let ResourcePayload::Resource { types, iri, .. } = &receipt.resource().payload else {
        return Err("encrypted business receipt returned the wrong Resource kind".into());
    };
    let original = receipt
        .original_list()
        .ok_or("encrypted business receipt lost its raw list witness")?;
    if response.id != "encrypted-hook-business-resource"
        || response.version != 1
        || response.commit_seq != 5
        || response.idempotent_replay != (expected_recovered_head == 5)
        || receipt.format_version() != 6
        || iri != "urn:encrypted:hook:transaction-recovery:payload-marker"
        || types.as_slice()
            != [
                " encrypted-type-a-marker",
                "encrypted-type-b-marker",
                "encrypted-type-z-marker",
            ]
        || original.original_values.as_slice()
            != [
                "encrypted-type-z-marker",
                " encrypted-type-a-marker",
                "encrypted-type-z-marker",
                "encrypted-type-b-marker",
            ]
        || receipt.resource_write_stamp() != Some(fixture.resource_gate_stamp)
        || receipt.audit().action != "resource.create_labeled"
        || receipt
            .audit()
            .hook
            .as_ref()
            .map(|hook| (&hook.stamp, hook.tag.as_deref()))
            != Some((&fixture.trigger_stamp, Some("reviewed")))
        || receipt.outbox().event_type != "resource.changed"
        || receipt.outbox().aggregate_id != "encrypted-hook-business-resource"
        || receipt
            .outbox()
            .hook
            .as_ref()
            .map(|hook| (&hook.stamp, hook.route.as_deref()))
            != Some((&fixture.event_stamp, Some("search-index")))
    {
        return Err("encrypted Hooked Resource recovery receipt is inconsistent".into());
    }
    let replay = writer.upsert_with_receipt(
        &database,
        "encrypted-hook-business-idempotency-marker",
        &request,
    )?;
    if !replay.response().idempotent_replay || replay.response().commit_seq != 5 {
        return Err("encrypted Hooked Resource replay did not remain unique".into());
    }
    let mut different: ResourceWriteRequest = request;
    different.payload = ResourcePayload::Resource {
        iri: "urn:encrypted:hook:transaction-recovery:different".into(),
        types: vec!["different".into()],
        scope: "test".into(),
    };
    if writer
        .upsert_with_receipt(
            &database,
            "encrypted-hook-business-idempotency-marker",
            &different,
        )
        .is_ok()
    {
        return Err("encrypted Hooked Resource replay accepted a different body".into());
    }
    database.ready()?;
    require_head(&database, 5, "encrypted business final")?;
    println!("ENCRYPTED_HOOK_BUSINESS_RECOVERY recovered={expected_recovered_head} final=5");
    Ok(())
}

fn business_request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id":"encrypted-hook-business-resource",
        "payload":{
            "kind":"resource",
            "iri":"urn:encrypted:hook:transaction-recovery:payload-marker",
            "types":[
                "encrypted-type-z-marker",
                " encrypted-type-a-marker",
                "encrypted-type-z-marker",
                "encrypted-type-b-marker"
            ],
            "scope":"encrypted-process-test"
        }
    }))
    .expect("static encrypted Hook business request must be valid")
}

fn open(
    directory: &std::path::Path,
    fixture: &RotationFixture,
    rule_faults: Option<HookRuleCommitFaultController>,
    resource_faults: Option<HookedResourceCommitFaultController>,
) -> Result<EncryptedDatabase, Box<dyn std::error::Error>> {
    let mut config = DatabaseConfig::new(directory).with_encryption(DatabaseEncryptionConfig::new(
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID,
    )?);
    config.hook_trust_roots = fixture.roots.clone();
    config.hook_rule_commit_faults = rule_faults;
    config.hooked_resource_commit_faults = resource_faults;
    let runtime =
        DatabaseRuntime::default().with_encryption_key_provider(Arc::new(ProcessKeyProvider))?;
    Ok(EncryptedDatabase::open(config, runtime)?)
}

fn writer(
    database: &EncryptedDatabase,
    authority: &Arc<QueryIdentityAuthority>,
) -> Result<cogniviumdb::engine::EncryptedResourceWriteCapability, Box<dyn std::error::Error>> {
    let principal = authority.issue(
        "tenant-a",
        "creator",
        7,
        [0x71; 32],
        QueryIdentityGrant {
            capabilities: BTreeSet::from(["resource.write".to_owned()]),
            agent: Some("hook-process-probe".into()),
            purpose: Some("research".into()),
            workspace: Some("space-a".into()),
            sources: Some(BTreeSet::from(["hook-transaction-probe".into()])),
            classifications: Some(BTreeSet::from(["internal".into()])),
            targets: None,
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )?;
    Ok(database.resource_write_capability(principal)?)
}

fn parse_point(value: &str) -> Result<HookCommitFaultPoint, Box<dyn std::error::Error>> {
    Ok(serde_json::from_value(serde_json::Value::String(
        value.to_owned(),
    ))?)
}

fn require_head(
    database: &EncryptedDatabase,
    expected: u64,
    label: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let actual = database.commit_seq()?;
    if actual != expected {
        return Err(format!("{label} head {actual} differs from {expected}").into());
    }
    Ok(())
}
