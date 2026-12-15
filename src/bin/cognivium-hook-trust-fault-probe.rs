//! Test-only real-process probe for Hook trust file and commit crash boundaries.

use std::{
    fmt::Debug,
    fs::{self, OpenOptions},
    io::Write as _,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use clap::{Parser, Subcommand, ValueEnum};
use cognivium_common::Digest;
use cognivium_hook_ir::{
    Action as HookAction, Clause as HookClause, Field as HookField, HOOK_TRUST_STAGES,
    HookTrustSnapshotV2, ResourceListField, Rule as HookRule, RuleStamp, Stage, TrustHead,
    TrustLineage, TrustTransitionDocument, TrustedKey, TrustedKeys, hook_catalog_digest,
};
use cognivium_private_file::{
    PrivateFileReplacePoint, PrivateJsonReplacement, read_private_bytes,
    replace_private_json_configuration_with_hook,
};
use cognivium_testkit::fault::{FaultAction, FaultController};
use cogniviumdb::api::{ApiKeys, AuthenticatedResourceWrite};
use cogniviumdb::engine::{
    Database, DatabaseConfig, HookCommitFaultPoint, HookRuleCommitFaultController,
    HookTrustCommitFaultController, HookTrustCommitFaultPoint, HookedResourceCommitFaultController,
    ObjectPolicyPrincipal, ObjectPolicyRequestScope,
};
use cogniviumdb::model::{
    HookRulePublishRequest, HookTrustTransitionRequest, ObjectPolicyPublishRequest,
    ResourcePayload, ResourceWriteRequest,
};
use cogniviumdb::{ObjectPolicyFilePublishOptions, ObjectSecurityAnchorControl};
use serde::Deserialize;

#[path = "cognivium_hook_trust_fault_probe/encrypted.rs"]
mod encrypted;

const MAXIMUM_FILE_BYTES: u64 = 64 * 1024;
const MAXIMUM_FIXTURE_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ProbeAction {
    None,
    Error,
    Panic,
    Pause,
}

#[derive(Debug, Parser)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    File {
        #[arg(long)]
        target: PathBuf,
        #[arg(long)]
        candidate: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    CommitSeed {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    CommitFault {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    CommitVerify {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    RuleSeed {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    RuleFault {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    RuleVerify {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    BusinessSeed {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    BusinessFault {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    BusinessVerify {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    EncryptedRuleSeed {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    EncryptedRuleFault {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    EncryptedRuleVerify {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        expected_recovered_head: u64,
    },
    EncryptedBusinessSeed {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
    },
    EncryptedBusinessFault {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        point: String,
        #[arg(long, value_enum)]
        action: ProbeAction,
        #[arg(long)]
        marker: Option<PathBuf>,
    },
    EncryptedBusinessVerify {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long)]
        fixture: PathBuf,
        #[arg(long)]
        expected_recovered_head: u64,
    },
}

struct RotationFixture {
    roots: TrustedKeys,
    old_rule: HookRulePublishRequest,
    retired_rule: HookRulePublishRequest,
    next_rule: HookRulePublishRequest,
    resource_gate_rule: HookRulePublishRequest,
    resource_gate_stamp: RuleStamp,
    trigger_rule: HookRulePublishRequest,
    trigger_stamp: RuleStamp,
    event_rule: HookRulePublishRequest,
    event_stamp: RuleStamp,
    transition: HookTrustTransitionRequest,
    next_head: TrustHead,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedFixture {
    old_public_key_base64: String,
    next_public_key_base64: String,
    old_rule: HookRulePublishRequest,
    retired_rule: HookRulePublishRequest,
    next_rule: HookRulePublishRequest,
    resource_gate_rule: HookRulePublishRequest,
    trigger_rule: HookRulePublishRequest,
    event_rule: HookRulePublishRequest,
    transition: HookTrustTransitionRequest,
}

impl RotationFixture {
    fn load(path: &std::path::Path) -> Result<Self, Box<dyn std::error::Error>> {
        let bytes = read_private_bytes(
            path,
            "Hook trust signed fixture",
            MAXIMUM_FIXTURE_BYTES as u64,
        )?;
        let signed: SignedFixture = serde_json::from_slice(&bytes.bytes)?;
        let old_public_key = decode_public_key(&signed.old_public_key_base64)?;
        let next_public_key = decode_public_key(&signed.next_public_key_base64)?;
        let roots = TrustedKeys::from_operator_roots([
            TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-old".into(),
                public_key: old_public_key,
            },
            TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-next".into(),
                public_key: next_public_key,
            },
        ])
        .map_err(|_| "Hook trust signed fixture roots are invalid")?;
        let verified = verify_rule(&roots, &signed.old_rule, "key-old", Stage::ResourceWrite, 1)?;
        verify_rule(
            &roots,
            &signed.retired_rule,
            "key-old",
            Stage::ResourceWrite,
            2,
        )?;
        verify_rule(
            &roots,
            &signed.next_rule,
            "key-next",
            Stage::ResourceWrite,
            2,
        )?;
        let resource_gate = verify_rule(
            &roots,
            &signed.resource_gate_rule,
            "key-old",
            Stage::ResourceWrite,
            1,
        )?;
        let trigger = verify_rule(
            &roots,
            &signed.trigger_rule,
            "key-old",
            Stage::ResourceTrigger,
            1,
        )?;
        let event = verify_rule(&roots, &signed.event_rule, "key-old", Stage::Event, 1)?;
        validate_business_rule_contracts(
            &signed.resource_gate_rule,
            &signed.trigger_rule,
            &signed.event_rule,
        )?;
        let old_stamp = RuleStamp {
            generation: verified.generation(),
            digest: *verified.digest(),
        };
        let stamps =
            HOOK_TRUST_STAGES.map(|stage| (stage == Stage::ResourceWrite).then_some(old_stamp));
        let catalog_digest = hook_catalog_digest("tenant-a", stamps)
            .map_err(|_| "Hook trust signed fixture catalog is invalid")?;
        let document: TrustTransitionDocument =
            serde_json::from_str(&signed.transition.change.document)?;
        if document.catalog_digest != catalog_digest {
            return Err("Hook trust signed fixture catalog digest differs".into());
        }
        let previous_signature =
            decode_signature(&signed.transition.change.previous_signature_base64)?;
        let next_signature = decode_signature(&signed.transition.change.next_signature_base64)?;
        let next_head = roots
            .verify_trust_transition(
                signed.transition.change.document.as_bytes(),
                &previous_signature,
                &next_signature,
                "tenant-a",
                &TrustHead::genesis("key-old"),
                catalog_digest,
            )
            .map_err(|_| "Hook trust signed fixture transition is invalid")?
            .next_head();
        Ok(Self {
            roots,
            old_rule: signed.old_rule,
            retired_rule: signed.retired_rule,
            next_rule: signed.next_rule,
            resource_gate_rule: signed.resource_gate_rule,
            resource_gate_stamp: RuleStamp {
                generation: resource_gate.generation(),
                digest: *resource_gate.digest(),
            },
            trigger_rule: signed.trigger_rule,
            trigger_stamp: RuleStamp {
                generation: trigger.generation(),
                digest: *trigger.digest(),
            },
            event_rule: signed.event_rule,
            event_stamp: RuleStamp {
                generation: event.generation(),
                digest: *event.digest(),
            },
            transition: signed.transition,
            next_head,
        })
    }

    fn snapshot(&self, hardened: bool) -> HookTrustSnapshotV2 {
        let heads = if hardened {
            vec![self.next_head.clone()]
        } else {
            vec![TrustHead::genesis("key-old"), self.next_head.clone()]
        };
        HookTrustSnapshotV2::new(
            self.roots.clone(),
            [TrustLineage::new("tenant-a", "key-old", heads, &self.roots).unwrap()],
        )
        .unwrap()
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Arguments::parse().command {
        Command::File {
            target,
            candidate,
            point,
            action,
            marker,
        } => replace_file(target, candidate, &point, action, marker)?,
        Command::CommitSeed { directory, fixture } => commit_seed(directory, fixture)?,
        Command::CommitFault {
            directory,
            fixture,
            point,
            action,
            marker,
        } => commit_fault(directory, fixture, &point, action, marker)?,
        Command::CommitVerify { directory, fixture } => commit_verify(directory, fixture)?,
        Command::RuleSeed { directory, fixture } => rule_seed(directory, fixture)?,
        Command::RuleFault {
            directory,
            fixture,
            point,
            action,
            marker,
        } => rule_fault(directory, fixture, &point, action, marker)?,
        Command::RuleVerify { directory, fixture } => rule_verify(directory, fixture)?,
        Command::BusinessSeed { directory, fixture } => business_seed(directory, fixture)?,
        Command::BusinessFault {
            directory,
            fixture,
            point,
            action,
            marker,
        } => business_fault(directory, fixture, &point, action, marker)?,
        Command::BusinessVerify { directory, fixture } => business_verify(directory, fixture)?,
        Command::EncryptedRuleSeed { directory, fixture } => {
            encrypted::rule_seed(directory, fixture)?
        }
        Command::EncryptedRuleFault {
            directory,
            fixture,
            point,
            action,
            marker,
        } => encrypted::rule_fault(directory, fixture, &point, action, marker)?,
        Command::EncryptedRuleVerify {
            directory,
            fixture,
            expected_recovered_head,
        } => encrypted::rule_verify(directory, fixture, expected_recovered_head)?,
        Command::EncryptedBusinessSeed { directory, fixture } => {
            encrypted::business_seed(directory, fixture)?
        }
        Command::EncryptedBusinessFault {
            directory,
            fixture,
            point,
            action,
            marker,
        } => encrypted::business_fault(directory, fixture, &point, action, marker)?,
        Command::EncryptedBusinessVerify {
            directory,
            fixture,
            expected_recovered_head,
        } => encrypted::business_verify(directory, fixture, expected_recovered_head)?,
    }
    Ok(())
}

fn replace_file(
    target: PathBuf,
    candidate: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point = private_point(point)?;
    let current = read_private_bytes(&target, "Hook trust fault target", MAXIMUM_FILE_BYTES)?;
    let candidate =
        read_private_bytes(&candidate, "Hook trust fault candidate", MAXIMUM_FILE_BYTES)?;
    let current_digest = Digest::blake3(&current.bytes).value;
    let candidate_digest = Digest::blake3(&candidate.bytes).value;
    let controller = FaultController::default();
    arm(&controller, point, action, marker)?;
    replace_private_json_configuration_with_hook(
        PrivateJsonReplacement {
            target: &target,
            expected_identity: &current.identity,
            current_semantic_digest: &current_digest,
            candidate: &candidate.bytes,
            candidate_semantic_digest: &candidate_digest,
            archive_namespace: "hook-trust-fault",
            label: "Hook trust fault target",
            maximum_bytes: MAXIMUM_FILE_BYTES,
        },
        |bytes| Ok::<_, std::convert::Infallible>(Digest::blake3(bytes).value),
        |observed| controller.hit(observed),
    )?;
    Ok(())
}

fn commit_seed(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = Database::open(config(&directory, &fixture, false, None))?;
    let admin = principal(true);
    database.publish_object_policy(&admin, "hook-fault-policy", &policy_request())?;
    database.publish_hook_rule(&admin, "hook-fault-old-rule", &fixture.old_rule)?;
    if database.metrics()?.commit_seq != 2 {
        return Err("Hook trust fault seed has an unexpected durable head".into());
    }
    Ok(())
}

fn commit_fault(
    directory: PathBuf,
    fixture_path: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point: HookTrustCommitFaultPoint =
        serde_json::from_value(serde_json::Value::String(point.to_owned()))?;
    let controller = HookTrustCommitFaultController::default();
    arm(&controller, point, action, marker)?;
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = Database::open(config(&directory, &fixture, false, Some(controller)))?;
    database.rotate_hook_trust(&principal(false), "hook-trust-fault", &fixture.transition)?;
    Err("Hook trust commit fault did not trigger".into())
}

fn commit_verify(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = Database::open(config(&directory, &fixture, false, None))?;
    let recovered = database.metrics()?.commit_seq;
    if !matches!(recovered, 2 | 3) {
        return Err("Hook trust fault recovery exposed an invalid head".into());
    }
    let response =
        database.rotate_hook_trust(&principal(false), "hook-trust-fault", &fixture.transition)?;
    if response.commit_seq != 3 || response.idempotent_replay != (recovered == 3) {
        return Err("Hook trust fault recovery violated idempotent replay".into());
    }
    if database.metrics()?.commit_seq != 3 {
        return Err("Hook trust fault recovery did not converge at head three".into());
    }
    let rotations = database
        .audit("tenant-a", 0, 32)?
        .into_iter()
        .filter(|event| event.action == "security.hook.trust.rotate")
        .count();
    let routed = database
        .outbox("tenant-a", 0, 32)?
        .into_iter()
        .filter(|event| event.event_type == "security.hook.trust.rotated")
        .count();
    if rotations != 1 || routed != 1 {
        return Err("Hook trust fault recovery duplicated audit or Outbox".into());
    }
    if database
        .publish_hook_rule(
            &principal(false),
            "hook-fault-retired",
            &fixture.retired_rule,
        )
        .is_ok()
    {
        return Err("retired Hook trust key retained future authority".into());
    }
    database.publish_hook_rule(&principal(false), "hook-fault-next", &fixture.next_rule)?;
    if database.metrics()?.commit_seq != 4 {
        return Err("next Hook trust key did not publish exactly once".into());
    }
    drop(database);

    let hardened = Database::open(config(&directory, &fixture, true, None))?;
    let replay =
        hardened.rotate_hook_trust(&principal(false), "hook-trust-fault", &fixture.transition)?;
    if !replay.idempotent_replay || replay.commit_seq != 3 || hardened.verify()?.commit_seq != 4 {
        return Err("hardened Hook trust recovery is inconsistent".into());
    }
    println!("HOOK_TRUST_COMMIT_RECOVERY recovered={recovered} final=4");
    Ok(())
}

fn rule_seed(directory: PathBuf, fixture_path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = Database::open(config(&directory, &fixture, false, None))?;
    database.publish_object_policy(
        &principal(true),
        "hook-rule-fault-policy",
        &policy_request(),
    )?;
    if database.metrics()?.commit_seq != 1 {
        return Err("Hook rule fault seed has an unexpected durable head".into());
    }
    Ok(())
}

fn rule_fault(
    directory: PathBuf,
    fixture_path: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point: HookCommitFaultPoint =
        serde_json::from_value(serde_json::Value::String(point.to_owned()))?;
    let controller = HookRuleCommitFaultController::default();
    arm(&controller, point, action, marker)?;
    let fixture = RotationFixture::load(&fixture_path)?;
    let mut database_config = config(&directory, &fixture, false, None);
    database_config.hook_rule_commit_faults = Some(controller);
    let database = Database::open(database_config)?;
    database.publish_hook_rule(
        &principal(false),
        "hook-rule-fault-generation-one",
        &fixture.old_rule,
    )?;
    Err("Hook rule commit fault did not trigger".into())
}

fn rule_verify(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let database = Database::open(config(&directory, &fixture, false, None))?;
    let recovered = database.metrics()?.commit_seq;
    if !matches!(recovered, 1 | 2) {
        return Err("Hook rule fault recovery exposed an invalid head".into());
    }
    let first = database.publish_hook_rule(
        &principal(false),
        "hook-rule-fault-generation-one",
        &fixture.old_rule,
    )?;
    if first.commit_seq != 2 || first.idempotent_replay != (recovered == 2) {
        return Err("Hook rule recovery violated generation-one idempotency".into());
    }
    let publications = database
        .audit("tenant-a", 0, 32)?
        .into_iter()
        .filter(|event| event.action == "security.hook.publish")
        .count();
    let routed = database
        .outbox("tenant-a", 0, 32)?
        .into_iter()
        .filter(|event| event.event_type == "security.hook.changed")
        .count();
    if publications != 1 || routed != 1 {
        return Err("Hook rule recovery duplicated generation-one Audit or Outbox".into());
    }
    let rejected: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
        "id":"hook-rule-native-write-must-fail",
        "payload":{"kind":"resource","iri":"urn:hook-rule:native","scope":"test"}
    }))?;
    if database
        .upsert_resource("tenant-a", "hook-rule-native-write-must-fail", &rejected)
        .is_ok()
    {
        return Err("recovered Hook rule did not close the native write path".into());
    }
    let second = database.publish_hook_rule(
        &principal(false),
        "hook-rule-fault-generation-two",
        &fixture.retired_rule,
    )?;
    if second.commit_seq != 3 || second.idempotent_replay {
        return Err("Hook rule recovery did not accept the exact next generation".into());
    }
    if database
        .publish_hook_rule(
            &principal(false),
            "hook-rule-fault-wrong-authority",
            &fixture.next_rule,
        )
        .is_ok()
    {
        return Err("Hook rule recovery accepted a non-active signing key".into());
    }
    if database.metrics()?.commit_seq != 3 || database.verify()?.commit_seq != 3 {
        return Err("Hook rule recovery did not converge at verified head three".into());
    }
    println!("HOOK_RULE_COMMIT_RECOVERY recovered={recovered} final=3");
    Ok(())
}

fn business_seed(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    fs::create_dir_all(&directory)?;
    let source = directory.join("source");
    fs::create_dir(&source)?;
    fs::set_permissions(&source, fs::Permissions::from_mode(0o700))?;
    let control_path = directory.join("control.json");
    write_private_file(
        &control_path,
        serde_json::to_vec(&serde_json::json!({
            "format":"cognivium.security-anchor-control.v1",
            "source":source,
            "authority":"hook-transaction-fault",
            "mode":"publish",
            "refresh_interval_ms":10_000,
            "tenants":[{
                "tenant":"tenant-a",
                "subject":"admin-a",
                "identity_generation":7
            }]
        }))?,
    )?;
    let policy_path = directory.join("policy.json");
    write_private_file(&policy_path, business_policy_document().into_bytes())?;

    let database = Database::open(business_config(&directory, &fixture, None))?;
    let control = database.prepare_object_security_anchor_control(
        &control_path,
        &mut ObjectSecurityAnchorControl::startup_budget(),
    )?;
    control.publish_policy_file(
        &database,
        "tenant-a",
        &policy_path,
        ObjectPolicyFilePublishOptions {
            expected_generation: None,
            idempotency_key: "hook-business-policy",
            bootstrap: true,
        },
        &mut control.operation_budget(),
    )?;
    control.bind_tenant(&database, "tenant-a", "hook-business-bind")?;
    control.initialize_source(&database, &mut control.operation_budget())?;
    control.bootstrap_tenant(&database, "tenant-a", &mut control.operation_budget())?;
    let admin = principal(false);
    database.publish_hook_rule(
        &admin,
        "hook-business-resource-gate",
        &fixture.resource_gate_rule,
    )?;
    database.publish_hook_rule(
        &admin,
        "hook-business-resource-trigger",
        &fixture.trigger_rule,
    )?;
    database.publish_hook_rule(&admin, "hook-business-event", &fixture.event_rule)?;
    database.verify()?;
    Ok(())
}

fn business_fault(
    directory: PathBuf,
    fixture_path: PathBuf,
    point: &str,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let point: HookCommitFaultPoint =
        serde_json::from_value(serde_json::Value::String(point.to_owned()))?;
    let controller = HookedResourceCommitFaultController::default();
    arm(&controller, point, action, marker)?;
    let fixture = RotationFixture::load(&fixture_path)?;
    let (database, control) = open_business(&directory, &fixture, Some(controller))?;
    let write = authorize_business_write(&database, control)?;
    write.upsert(&database, "hook-business-write", &business_write_request())?;
    Err("Hooked Resource commit fault did not trigger".into())
}

fn business_verify(
    directory: PathBuf,
    fixture_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = RotationFixture::load(&fixture_path)?;
    let (database, control) = open_business(&directory, &fixture, None)?;
    let recovered = database.metrics()?.commit_seq;
    let existed = database
        .resource("tenant-a", "hook-business-resource", None)
        .is_ok();
    let write = authorize_business_write(&database, control)?;
    let receipt = write.upsert(&database, "hook-business-write", &business_write_request())?;
    if receipt.id != "hook-business-resource"
        || receipt.version != 1
        || receipt.idempotent_replay != existed
    {
        return Err("Hooked Resource recovery violated the durable write receipt".into());
    }
    let resource = database.resource("tenant-a", "hook-business-resource", None)?;
    let ResourcePayload::Resource { types, .. } = resource.payload else {
        return Err("Hooked Resource recovery returned the wrong resource kind".into());
    };
    if types != [" A", "a", "z"] {
        return Err("Hooked Resource recovery lost canonicalized Resource Gate output".into());
    }
    let audits: Vec<_> = database
        .audit("tenant-a", 0, 256)?
        .into_iter()
        .filter(|event| {
            event.commit_seq == receipt.commit_seq
                && event.action == "resource.create_labeled"
                && event.subject == "creator"
        })
        .collect();
    if audits.len() != 1
        || audits[0]
            .hook
            .as_ref()
            .map(|hook| (&hook.stamp, hook.tag.as_deref()))
            != Some((&fixture.trigger_stamp, Some("reviewed")))
    {
        return Err("Hooked Resource recovery lost or duplicated Trigger Audit proof".into());
    }
    let outbox: Vec<_> = database
        .outbox("tenant-a", 0, 256)?
        .into_iter()
        .filter(|event| {
            event.commit_seq == receipt.commit_seq
                && event.event_type == "resource.changed"
                && event.aggregate_id == "hook-business-resource"
        })
        .collect();
    if outbox.len() != 1
        || outbox[0]
            .hook
            .as_ref()
            .map(|hook| (&hook.stamp, hook.route.as_deref()))
            != Some((&fixture.event_stamp, Some("search-index")))
    {
        return Err("Hooked Resource recovery lost or duplicated Event Outbox proof".into());
    }
    let verified = database.verify()?.commit_seq;
    if verified != database.metrics()?.commit_seq {
        return Err("Hooked Resource recovery did not converge at the verified head".into());
    }
    println!(
        "HOOK_BUSINESS_COMMIT_RECOVERY recovered={recovered} final={verified} gate_generation={}",
        fixture.resource_gate_stamp.generation
    );
    Ok(())
}

fn open_business(
    directory: &Path,
    fixture: &RotationFixture,
    faults: Option<HookedResourceCommitFaultController>,
) -> Result<(Database, Arc<ObjectSecurityAnchorControl>), Box<dyn std::error::Error>> {
    let database = Database::open(business_config(directory, fixture, faults))?;
    let control = database.prepare_object_security_anchor_control(
        &directory.join("control.json"),
        &mut ObjectSecurityAnchorControl::startup_budget(),
    )?;
    let report = control.refresh(&database, &AtomicBool::new(false))?;
    if report.current != 1 || report.failed != 0 || report.cancelled {
        return Err("Hooked Resource security anchor did not recover current".into());
    }
    Ok((database, control))
}

fn authorize_business_write(
    database: &Database,
    control: Arc<ObjectSecurityAnchorControl>,
) -> Result<AuthenticatedResourceWrite, Box<dyn std::error::Error>> {
    let keys = ApiKeys::parse(
        "hook-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )?;
    Ok(AuthenticatedResourceWrite::authorize(
        database,
        keys.authorizer(),
        control,
        "tenant-a",
        b"hook-writer",
        Some("research"),
        Some("space-a"),
    )?)
}

fn business_config(
    directory: &Path,
    fixture: &RotationFixture,
    faults: Option<HookedResourceCommitFaultController>,
) -> DatabaseConfig {
    let mut config = config(&directory.join("db"), fixture, false, None);
    config.hooked_resource_commit_faults = faults;
    config
}

fn business_policy_document() -> String {
    serde_json::json!({
        "format":"cognivium.object-policy.v1",
        "tenant":"tenant-a",
        "generation":1,
        "create_defaults":{
            "classification":"internal",
            "source":"hook-transaction-probe",
            "labels":{"review":"pending"}
        },
        "rules":[
            {
                "id":"manage",
                "effect":"allow",
                "actions":["security.policy.manage"],
                "selector":{"subjects":["admin-a"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}
            },
            {
                "id":"create-writer",
                "effect":"allow",
                "actions":["resource.write"],
                "selector":{
                    "subjects":["creator"],
                    "workspaces":["space-a"],
                    "purposes":["research"]
                },
                "fields":{"all":true,"names":[]}
            }
        ]
    })
    .to_string()
}

fn business_write_request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id":"hook-business-resource",
        "payload":{
            "kind":"resource",
            "iri":"urn:hook:transaction-recovery",
            "types":["z"," A","z","a"],
            "scope":"test"
        }
    }))
    .expect("static Hook business request must be valid")
}

fn write_private_file(path: &Path, bytes: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(())
}

fn config(
    directory: &std::path::Path,
    fixture: &RotationFixture,
    hardened: bool,
    faults: Option<HookTrustCommitFaultController>,
) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(directory);
    config.hook_trust_snapshot = Some(fixture.snapshot(hardened));
    config.hook_trust_commit_faults = faults;
    config
}

fn principal(bootstrap: bool) -> ObjectPolicyPrincipal {
    let scope = ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace: None,
    };
    if bootstrap {
        ObjectPolicyPrincipal::bootstrap("tenant-a", "admin-a", 7, [0x51; 32], scope).unwrap()
    } else {
        ObjectPolicyPrincipal::authenticated("tenant-a", "admin-a", 7, [0x51; 32], scope).unwrap()
    }
}

fn policy_request() -> ObjectPolicyPublishRequest {
    ObjectPolicyPublishRequest {
        document: serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":1,
            "rules":[{
                "id":"manage",
                "effect":"allow",
                "actions":["security.policy.manage"],
                "selector":{"subjects":["admin-a"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}
            }]
        })
        .to_string(),
        expected_generation: None,
        deadline_ms: 30_000,
    }
}

fn decode_public_key(value: &str) -> Result<[u8; 32], Box<dyn std::error::Error>> {
    let decoded = STANDARD_NO_PAD.decode(value.as_bytes())?;
    if STANDARD_NO_PAD.encode(&decoded) != value {
        return Err("Hook trust public key Base64 is not canonical".into());
    }
    decoded
        .try_into()
        .map_err(|_| "Hook trust public key must contain 32 bytes".into())
}

fn decode_signature(value: &str) -> Result<[u8; 64], Box<dyn std::error::Error>> {
    let decoded = STANDARD_NO_PAD.decode(value.as_bytes())?;
    if STANDARD_NO_PAD.encode(&decoded) != value {
        return Err("Hook trust signature Base64 is not canonical".into());
    }
    decoded
        .try_into()
        .map_err(|_| "Hook trust signature must contain 64 bytes".into())
}

fn verify_rule(
    roots: &TrustedKeys,
    request: &HookRulePublishRequest,
    key_id: &str,
    stage: Stage,
    generation: u64,
) -> Result<cognivium_hook_ir::VerifiedRule, Box<dyn std::error::Error>> {
    let signature = decode_signature(&request.change.signature_base64)?;
    roots
        .verify_rule(
            request.change.document.as_bytes(),
            &signature,
            "tenant-a",
            key_id,
            stage,
            generation,
        )
        .map_err(|_| "Hook trust signed fixture rule is invalid".into())
}

fn validate_business_rule_contracts(
    resource_gate: &HookRulePublishRequest,
    trigger: &HookRulePublishRequest,
    event: &HookRulePublishRequest,
) -> Result<(), Box<dyn std::error::Error>> {
    let resource_gate: HookRule = serde_json::from_str(&resource_gate.change.document)?;
    let trigger: HookRule = serde_json::from_str(&trigger.change.document)?;
    let event: HookRule = serde_json::from_str(&event.change.document)?;
    if resource_gate.clauses
        != [HookClause {
            field: HookField::Subject,
            equals: "creator".into(),
        }]
        || resource_gate.action
            != (HookAction::CanonicalizeResourceList {
                field: ResourceListField::Types,
            })
        || trigger.clauses
            != [HookClause {
                field: HookField::ResourceKind,
                equals: "resource".into(),
            }]
        || trigger.action
            != (HookAction::TagAudit {
                tag: "reviewed".into(),
            })
        || event.clauses
            != [HookClause {
                field: HookField::EventType,
                equals: "resource.changed".into(),
            }]
        || event.action
            != (HookAction::RouteOutbox {
                route: "search-index".into(),
            })
    {
        return Err("Hook business fixture differs from the certified contract".into());
    }
    Ok(())
}

fn arm<P: Copy + Eq + Debug>(
    controller: &FaultController<P>,
    point: P,
    action: ProbeAction,
    marker: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    match action {
        ProbeAction::None => Ok(()),
        ProbeAction::Error => controller
            .arm(point, 1, FaultAction::Error)
            .map_err(Into::into),
        ProbeAction::Panic => controller
            .arm(point, 1, FaultAction::Panic)
            .map_err(Into::into),
        ProbeAction::Pause => controller
            .arm_pause(
                point,
                1,
                marker.ok_or("pause action requires a marker")?,
                b"hook-trust-fault-ready".to_vec(),
            )
            .map_err(Into::into),
    }
}

fn private_point(value: &str) -> Result<PrivateFileReplacePoint, Box<dyn std::error::Error>> {
    Ok(match value {
        "staging_created" => PrivateFileReplacePoint::StagingCreated,
        "staging_written" => PrivateFileReplacePoint::StagingWritten,
        "staging_synchronized" => PrivateFileReplacePoint::StagingSynchronized,
        "staging_verified" => PrivateFileReplacePoint::StagingVerified,
        "archive_published" => PrivateFileReplacePoint::ArchivePublished,
        "archive_synchronized" => PrivateFileReplacePoint::ArchiveSynchronized,
        "archive_directory_synchronized" => PrivateFileReplacePoint::ArchiveDirectorySynchronized,
        "target_revalidated" => PrivateFileReplacePoint::TargetRevalidated,
        "target_replaced" => PrivateFileReplacePoint::TargetReplaced,
        "parent_synchronized" => PrivateFileReplacePoint::ParentSynchronized,
        "target_verified" => PrivateFileReplacePoint::TargetVerified,
        _ => return Err("unknown private Hook trust fault point".into()),
    })
}
