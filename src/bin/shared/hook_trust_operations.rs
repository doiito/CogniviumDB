//! Shared offline Hook trust migrate/prepare/harden orchestration.

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt,
    path::PathBuf,
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use clap::Subcommand;
use cognivium_common::StableError;
use cognivium_hook_ir::{
    HookTrustSnapshotPlan, HookTrustSnapshotPlanKind, HookTrustSnapshotV2, TrustHead, TrustLineage,
};
use cognivium_private_file::{PrivateJsonReplacement, replace_private_json_configuration};
use serde::Serialize;

use crate::hook_trust_options::{
    HookTrustOptions, LoadedHookTrust, MAX_FILE_BYTES, ParsedHookTrust, decode_bytes, encode_v2,
};

const TRANSITION_LABEL: &str = "Hook trust transition";

#[derive(Clone)]
pub(crate) struct GenesisSelection {
    tenant: String,
    key_id: String,
}

impl std::str::FromStr for GenesisSelection {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (tenant, key_id) = value
            .split_once('=')
            .ok_or_else(|| "genesis must use tenant=key-id".to_owned())?;
        if tenant.is_empty()
            || key_id.is_empty()
            || value.matches('=').count() != 1
            || tenant.len() > 128
            || key_id.len() > 64
        {
            return Err("genesis must use one bounded tenant=key-id pair".into());
        }
        Ok(Self {
            tenant: tenant.to_owned(),
            key_id: key_id.to_owned(),
        })
    }
}

impl fmt::Debug for GenesisSelection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GenesisSelection")
            .field("tenant", &self.tenant)
            .field("key_id", &self.key_id)
            .finish()
    }
}

#[derive(Clone, Subcommand)]
pub(crate) enum HookTrustOperation {
    /// Convert a legacy v1 file into a generated v2 single-head snapshot.
    Migrate {
        /// Exact tenant=key-id genesis selection; one is required per tenant.
        #[arg(long = "genesis", required = true)]
        genesis: Vec<GenesisSelection>,
    },
    /// Verify and install an exact single-to-dual v2 candidate.
    Prepare {
        /// Private v2 candidate file; it is read exactly once.
        #[arg(long)]
        candidate_file: PathBuf,
        /// Private HookTrustTransitionChange JSON file.
        #[arg(long)]
        transition_file: PathBuf,
    },
    /// Generate and install a dual-to-next-single v2 snapshot.
    Harden {
        /// The one tenant whose durable transition has completed.
        #[arg(long)]
        tenant: String,
    },
}

impl fmt::Debug for HookTrustOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Migrate { genesis } => formatter
                .debug_struct("Migrate")
                .field("genesis", genesis)
                .finish(),
            Self::Prepare { .. } => formatter
                .debug_struct("Prepare")
                .field("candidate_file", &"[REDACTED]")
                .field("transition_file", &"[REDACTED]")
                .finish(),
            Self::Harden { tenant } => formatter
                .debug_struct("Harden")
                .field("tenant", tenant)
                .finish(),
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct HookTrustOperationReceipt {
    schema_version: u16,
    operation: &'static str,
    tenant: Option<String>,
    source_digest: String,
    candidate_digest: String,
    archived_digest: String,
    installed_bytes: u64,
}

pub(crate) fn execute(
    options: &HookTrustOptions,
    operation: HookTrustOperation,
    verify: impl FnOnce(&ParsedHookTrust) -> Result<(), Box<dyn Error>>,
) -> Result<HookTrustOperationReceipt, Box<dyn Error>> {
    let current = options.load_exact()?;
    let (candidate, bytes, plan) = match operation {
        HookTrustOperation::Migrate { genesis } => migrate(&current, genesis)?,
        HookTrustOperation::Prepare {
            candidate_file,
            transition_file,
        } => prepare(&current, candidate_file, transition_file)?,
        HookTrustOperation::Harden { tenant } => harden(&current, &tenant)?,
    };
    verify(&candidate)?;
    publish(current, candidate, bytes, plan)
}

fn migrate(
    current: &LoadedHookTrust,
    genesis: Vec<GenesisSelection>,
) -> Result<(ParsedHookTrust, Vec<u8>, HookTrustSnapshotPlan), Box<dyn Error>> {
    let roots = current
        .parsed()
        .legacy_roots()
        .ok_or_else(|| invalid("migrate requires a legacy v1 source"))?;
    let mut selections = BTreeMap::new();
    for selection in genesis {
        if selections
            .insert(selection.tenant, selection.key_id)
            .is_some()
        {
            return Err(invalid("migrate contains a duplicate tenant selection").into());
        }
    }
    let tenants: BTreeSet<_> = roots
        .operator_roots()
        .map(|(tenant, _, _)| tenant.to_owned())
        .collect();
    if tenants.is_empty() || tenants.len() != selections.len() {
        return Err(invalid("migrate requires exactly one selection per tenant").into());
    }
    let mut lineages = Vec::with_capacity(tenants.len());
    for tenant in tenants {
        let key_id = selections
            .remove(&tenant)
            .ok_or_else(|| invalid("migrate is missing a tenant selection"))?;
        if !roots.contains_key(&tenant, &key_id) {
            return Err(invalid("migrate selected an unknown tenant key").into());
        }
        lineages.push(
            TrustLineage::new(
                tenant,
                key_id.clone(),
                vec![TrustHead::genesis(key_id)],
                roots,
            )
            .map_err(|_| invalid("migrate candidate is invalid"))?,
        );
    }
    let snapshot = HookTrustSnapshotV2::new(roots.clone(), lineages)
        .map_err(|_| invalid("migrate candidate is invalid"))?;
    let plan = snapshot
        .plan_migration_from(roots)
        .map_err(|_| invalid("migrate plan is invalid"))?;
    let bytes = encode_v2(&snapshot)?;
    Ok((ParsedHookTrust::V2(snapshot), bytes, plan))
}

fn prepare(
    current: &LoadedHookTrust,
    candidate_file: PathBuf,
    transition_file: PathBuf,
) -> Result<(ParsedHookTrust, Vec<u8>, HookTrustSnapshotPlan), Box<dyn Error>> {
    let source = current
        .parsed()
        .snapshot()
        .ok_or_else(|| invalid("prepare requires a v2 source"))?;
    let candidate_bytes = cognivium_private_file::read_private_bytes(
        &candidate_file,
        "Hook trust candidate",
        MAX_FILE_BYTES,
    )?
    .bytes;
    let candidate = decode_bytes(&candidate_bytes)?;
    let candidate_snapshot = candidate
        .snapshot()
        .ok_or_else(|| invalid("prepare candidate must be v2"))?;
    let transition_bytes = cognivium_private_file::read_private_bytes(
        &transition_file,
        TRANSITION_LABEL,
        MAX_FILE_BYTES,
    )?
    .bytes;
    let change: cogniviumdb::model::HookTrustTransitionChange =
        serde_json::from_slice(&transition_bytes)
            .map_err(|_| invalid("prepare transition is invalid"))?;
    let previous = decode_signature(&change.previous_signature_base64)?;
    let next = decode_signature(&change.next_signature_base64)?;
    let plan = source
        .plan_prepare_to(
            candidate_snapshot,
            change.document.as_bytes(),
            &previous,
            &next,
        )
        .map_err(|_| invalid("prepare plan is invalid"))?;
    Ok((candidate, candidate_bytes, plan))
}

fn harden(
    current: &LoadedHookTrust,
    tenant: &str,
) -> Result<(ParsedHookTrust, Vec<u8>, HookTrustSnapshotPlan), Box<dyn Error>> {
    let source = current
        .parsed()
        .snapshot()
        .ok_or_else(|| invalid("harden requires a v2 source"))?;
    let selected = source
        .lineage(tenant)
        .ok_or_else(|| invalid("harden tenant is unavailable"))?;
    let [_, next] = selected.accepted_heads() else {
        return Err(invalid("harden requires an exact dual-head tenant").into());
    };
    let mut lineages = Vec::with_capacity(source.lineage_count());
    for (lineage_tenant, lineage) in source.lineages() {
        if lineage_tenant == tenant {
            lineages.push(
                TrustLineage::new(
                    lineage_tenant,
                    lineage.genesis_key_id(),
                    vec![next.clone()],
                    source.roots(),
                )
                .map_err(|_| invalid("harden candidate is invalid"))?,
            );
        } else {
            lineages.push(lineage.clone());
        }
    }
    let snapshot = HookTrustSnapshotV2::new(source.roots().clone(), lineages)
        .map_err(|_| invalid("harden candidate is invalid"))?;
    let plan = source
        .plan_harden_to(&snapshot)
        .map_err(|_| invalid("harden plan is invalid"))?;
    let bytes = encode_v2(&snapshot)?;
    Ok((ParsedHookTrust::V2(snapshot), bytes, plan))
}

fn publish(
    current: LoadedHookTrust,
    candidate: ParsedHookTrust,
    candidate_bytes: Vec<u8>,
    plan: HookTrustSnapshotPlan,
) -> Result<HookTrustOperationReceipt, Box<dyn Error>> {
    let source_digest = current.parsed().semantic_digest()?;
    let candidate_digest = candidate.semantic_digest()?;
    if plan.source_digest().value != source_digest
        || plan.candidate_digest().value != candidate_digest
    {
        return Err(invalid("Hook trust plan digest changed").into());
    }
    let replacement = replace_private_json_configuration(
        PrivateJsonReplacement {
            target: current.path(),
            expected_identity: current.identity(),
            current_semantic_digest: &source_digest,
            candidate: &candidate_bytes,
            candidate_semantic_digest: &candidate_digest,
            archive_namespace: "hook-trust",
            label: "Hook trust file",
            maximum_bytes: MAX_FILE_BYTES,
        },
        |bytes| decode_bytes(bytes).and_then(|parsed| parsed.semantic_digest()),
    )?;
    Ok(HookTrustOperationReceipt {
        schema_version: 1,
        operation: match plan.kind() {
            HookTrustSnapshotPlanKind::Migrate => "migrate",
            HookTrustSnapshotPlanKind::Prepare => "prepare",
            HookTrustSnapshotPlanKind::Harden => "harden",
        },
        tenant: plan.tenant().map(str::to_owned),
        source_digest,
        candidate_digest,
        archived_digest: replacement.archived_semantic_digest,
        installed_bytes: replacement.installed_bytes,
    })
}

fn decode_signature(value: &str) -> Result<[u8; 64], StableError> {
    if value.len() != 86 || !value.is_ascii() {
        return Err(invalid("prepare signature is invalid"));
    }
    let decoded = STANDARD_NO_PAD
        .decode(value.as_bytes())
        .map_err(|_| invalid("prepare signature is invalid"))?;
    if STANDARD_NO_PAD.encode(&decoded) != value {
        return Err(invalid("prepare signature is invalid"));
    }
    decoded
        .try_into()
        .map_err(|_| invalid("prepare signature is invalid"))
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("HOOK_TRUST_OPERATION", message)
}
