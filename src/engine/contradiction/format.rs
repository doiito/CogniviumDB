use super::*;
use cognivium_storage_api::{Mutation, MutationOperation, SnapshotRow};
use serde::Deserialize;

pub(in crate::engine) const RELATION_TYPE_URL: &str = "cognivium.contradiction.relation.v1";
pub(super) const ENDPOINT_TYPE_URL: &str = "cognivium.contradiction.endpoint.v1";
const RELATION_KEY_CONTEXT: &[u8] = b"cognivium.contradiction.storage-key.v1\0";
const RELATION_ID_CONTEXT: &[u8] = b"cognivium.contradiction.identity.v1\0";
const ENDPOINT_KEY_CONTEXT: &[u8] = b"cognivium.contradiction.endpoint-key.v1\0";
const RELATION_KEY_PREFIX: &str = "system:contradiction:1:";
const ENDPOINT_KEY_PREFIX: &str = "system:contradiction-endpoint:1:";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRelation {
    format_version: u16,
    relation: ContradictionRelation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct EndpointEntry {
    format_version: u16,
    pub(super) tenant_id: String,
    pub(super) claim_id: String,
    pub(super) peer_claim_id: String,
    pub(super) relation_id: String,
    pub(super) relation_system_from: u64,
}

pub(in crate::engine) fn relation_id(tenant: &str, first: &str, second: &str) -> String {
    let (left, right) = canonical_pair(first, second);
    let mut hasher = blake3::Hasher::new();
    hasher.update(RELATION_ID_CONTEXT);
    hash_field(&mut hasher, tenant);
    hash_field(&mut hasher, left);
    hash_field(&mut hasher, right);
    format!("contradiction:{}", hasher.finalize().to_hex())
}

pub(in crate::engine) fn relation_key(tenant: &str, relation_id: &str) -> ResourceId {
    ResourceId::parse(format!(
        "{RELATION_KEY_PREFIX}{}",
        digest_fields(RELATION_KEY_CONTEXT, &[tenant, relation_id])
    ))
    .expect("fixed-size contradiction relation key")
}

pub(super) fn endpoint_key(tenant: &str, claim_id: &str, relation_id: &str) -> ResourceId {
    let tenant = digest_fields(ENDPOINT_KEY_CONTEXT, &[tenant]);
    let claim = digest_fields(ENDPOINT_KEY_CONTEXT, &[claim_id]);
    let relation = digest_fields(ENDPOINT_KEY_CONTEXT, &[relation_id]);
    ResourceId::parse(format!("{ENDPOINT_KEY_PREFIX}{tenant}:{claim}:{relation}"))
        .expect("fixed-size contradiction endpoint key")
}

pub(super) fn endpoint_range(tenant: &str, claim_id: &str) -> (ResourceId, ResourceId) {
    let tenant = digest_fields(ENDPOINT_KEY_CONTEXT, &[tenant]);
    let claim = digest_fields(ENDPOINT_KEY_CONTEXT, &[claim_id]);
    let prefix = format!("{ENDPOINT_KEY_PREFIX}{tenant}:{claim}:");
    let lower = ResourceId::parse(format!("{prefix}{}", "0".repeat(64)))
        .expect("fixed-size endpoint lower bound");
    let upper = ResourceId::parse(format!("{prefix}{}", "g".repeat(64)))
        .expect("fixed-size endpoint upper bound");
    (lower, upper)
}

pub(in crate::engine) fn relation_mutation(relation: &ContradictionRelation) -> Result<Mutation> {
    validation::validate_relation(relation, true)?;
    Ok(Mutation {
        resource_id: relation_key(&relation.tenant_id, &relation.id),
        type_url: RELATION_TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&StoredRelation {
            format_version: 1,
            relation: relation.clone(),
        })?,
    })
}

pub(in crate::engine) fn endpoint_puts(relation: &ContradictionRelation) -> Result<[Mutation; 2]> {
    if relation.system_to.is_some() {
        return Err(corrupt_message(
            "current contradiction endpoint relation is closed",
        ));
    }
    Ok([
        endpoint_put(relation, &relation.left_claim_id, &relation.right_claim_id)?,
        endpoint_put(relation, &relation.right_claim_id, &relation.left_claim_id)?,
    ])
}

pub(in crate::engine) fn decode_relation(
    row: &SnapshotRow,
    tenant: &str,
    relation_id: &str,
) -> Result<ContradictionRelation> {
    let relation = decode_relation_row(row)?;
    if relation.tenant_id != tenant || relation.id != relation_id {
        return Err(corrupt_message(
            "contradiction relation physical and requested identity disagree",
        ));
    }
    Ok(relation)
}

pub(in crate::engine) fn decode_relation_row(row: &SnapshotRow) -> Result<ContradictionRelation> {
    let stored: StoredRelation = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("contradiction relation JSON: {error}")))?;
    validation::validate_relation(&stored.relation, true)?;
    if stored.format_version != 1
        || row.type_url != RELATION_TYPE_URL
        || row.schema_version != 1
        || row.resource_id != relation_key(&stored.relation.tenant_id, &stored.relation.id)
        || row.commit_seq.0 != stored.relation.system_from
    {
        return Err(corrupt_message(
            "contradiction relation physical and logical identity disagree",
        ));
    }
    Ok(stored.relation)
}

pub(super) fn decode_endpoint(row: &SnapshotRow) -> Result<EndpointEntry> {
    let entry: EndpointEntry = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("contradiction endpoint JSON: {error}")))?;
    if entry.format_version != 1
        || entry.tenant_id.trim().is_empty()
        || entry.claim_id.trim().is_empty()
        || entry.peer_claim_id.trim().is_empty()
        || entry.claim_id == entry.peer_claim_id
        || entry.relation_id.trim().is_empty()
        || entry.relation_system_from == 0
        || row.type_url != ENDPOINT_TYPE_URL
        || row.schema_version != 1
        || row.commit_seq.0 != entry.relation_system_from
        || row.resource_id != endpoint_key(&entry.tenant_id, &entry.claim_id, &entry.relation_id)
    {
        return Err(corrupt_message(
            "contradiction endpoint physical and logical identity disagree",
        ));
    }
    Ok(entry)
}

fn endpoint_put(
    relation: &ContradictionRelation,
    claim_id: &str,
    peer_claim_id: &str,
) -> Result<Mutation> {
    let entry = EndpointEntry {
        format_version: 1,
        tenant_id: relation.tenant_id.clone(),
        claim_id: claim_id.into(),
        peer_claim_id: peer_claim_id.into(),
        relation_id: relation.id.clone(),
        relation_system_from: relation.system_from,
    };
    Ok(Mutation {
        resource_id: endpoint_key(&entry.tenant_id, &entry.claim_id, &entry.relation_id),
        type_url: ENDPOINT_TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&entry)?,
    })
}

fn canonical_pair<'a>(first: &'a str, second: &'a str) -> (&'a str, &'a str) {
    if first <= second {
        (first, second)
    } else {
        (second, first)
    }
}

fn digest_fields(context: &[u8], fields: &[&str]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(context);
    for field in fields {
        hash_field(&mut hasher, field);
    }
    hasher.finalize().to_hex().to_string()
}

fn hash_field(hasher: &mut blake3::Hasher, field: &str) {
    let length = u64::try_from(field.len()).expect("x86-64/ARM64 string length fits u64");
    hasher.update(&length.to_le_bytes());
    hasher.update(field.as_bytes());
}
