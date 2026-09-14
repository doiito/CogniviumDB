use cognivium_deletion_api::DeletionRecord;
use cognivium_storage_api::{Mutation, MutationOperation, SnapshotRow};
use cognivium_types::ResourceId;
use serde::{Deserialize, Serialize};

use crate::engine::persistence::{corrupt_message, integration_corruption};
use crate::{Error, Result};

pub(super) const TYPE_URL: &str = "cognivium.deletion.record.v1";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDeletionRecord {
    format_version: u16,
    record: DeletionRecord,
}

pub(in crate::engine) fn key(tenant: &str, deletion_id: &str) -> ResourceId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.deletion.storage-key.v1\0");
    hash_field(&mut hasher, tenant);
    hash_field(&mut hasher, deletion_id);
    ResourceId::parse(format!("system:deletion:1:{}", hasher.finalize().to_hex()))
        .expect("fixed-size deletion storage key")
}

pub(in crate::engine) fn mutation(record: &DeletionRecord) -> Result<Mutation> {
    record.validate().map_err(integration_corruption)?;
    Ok(Mutation {
        resource_id: key(&record.intent.tenant_id, &record.deletion_id),
        type_url: TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&StoredDeletionRecord {
            format_version: 1,
            record: record.clone(),
        })?,
    })
}

pub(in crate::engine) fn decode(
    row: &SnapshotRow,
    tenant: &str,
    deletion_id: &str,
) -> Result<DeletionRecord> {
    let stored: StoredDeletionRecord = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("deletion ledger JSON is invalid: {error}")))?;
    stored.record.validate().map_err(integration_corruption)?;
    if stored.format_version != 1
        || row.resource_id != key(tenant, deletion_id)
        || row.type_url != TYPE_URL
        || row.schema_version != 1
        || row.commit_seq.0 != stored.record.revision_commit_seq
        || stored.record.intent.tenant_id != tenant
        || stored.record.deletion_id != deletion_id
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "deletion ledger physical and logical identity disagree".into(),
        });
    }
    Ok(stored.record)
}

fn hash_field(hasher: &mut blake3::Hasher, value: &str) {
    let length = u64::try_from(value.len()).expect("x86-64/ARM64 string length fits u64");
    hasher.update(&length.to_le_bytes());
    hasher.update(value.as_bytes());
}
