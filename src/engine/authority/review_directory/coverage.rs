//! Coverage for a complete locator prefix at a single authority head.
use std::fmt::Write;

use cognivium_common::checksum;

use super::super::format::{ProjectionSourceDigest, domains_v3_digest};
use super::super::read::authority_read_error;
use super::*;

const KEY_PREFIX: &str = "system:object-projection:4:coverage:";
const KEY_BYTES: usize = KEY_PREFIX.len() + 20;
const TYPE_URL: &str = "cognivium.object.coverage.v4";
const SCHEMA_VERSION: u32 = 1;
const BYTES: usize = 88;
const CRC_OFFSET: usize = 84;
pub(super) const MUTATION_FIELDS_BYTES: usize = KEY_BYTES + TYPE_URL.len() + BYTES + 3 * 16;

/// Issued after checking the exact persisted prefix or the canonical empty root.
#[derive(Clone, Copy)]
pub(in crate::engine) struct VerifiedReviewDirectoryPrefix(ProjectionSourceDigest);

impl VerifiedReviewDirectoryPrefix {
    pub(in crate::engine) fn load(
        snapshot: &dyn SnapshotReader,
        source: ProjectionSourceDigest,
        options: PointBatchOptions,
    ) -> Result<Option<Self>> {
        let deadline = options.deadline;
        verification::check_deadline(deadline)?;
        let head = source.head();
        if head == 0 {
            if source != ProjectionSourceDigest::empty() {
                return Err(corrupt_message("review directory empty source differs"));
            }
            return Ok(Some(Self(source)));
        }
        let key = key(head)?;
        let row = snapshot.get_row_with_payload_limit(&key, BYTES, options);
        verification::check_deadline(deadline)?;
        let Some(row) = row.map_err(authority_read_error)? else {
            return Ok(None);
        };
        Ok(Some(Self::verify_row(&row, source)?))
    }

    pub(super) fn verify_row(
        row: &cognivium_storage_api::SnapshotRow,
        source: ProjectionSourceDigest,
    ) -> Result<Self> {
        let head = source.head();
        if head == 0
            || row.resource_id != key(head)?
            || row.commit_seq.0 != head
            || row.type_url != TYPE_URL
            || row.schema_version != SCHEMA_VERSION
            || row.payload.as_slice() != encode(source).as_slice()
        {
            return Err(corrupt_message(
                "review directory coverage differs from the canonical authority prefix",
            ));
        }
        Ok(Self(source))
    }

    pub(in crate::engine) fn advance(self, source: ProjectionSourceDigest) -> Result<Self> {
        if self.0.head().checked_add(1) != Some(source.head()) {
            return Err(corrupt_message(
                "review directory coverage is not consecutive",
            ));
        }
        Ok(Self(source))
    }

    pub(super) fn mutation(self) -> Result<Mutation> {
        coverage_mutation(self.0)
    }
}

/// Backfill stages this row in its unpublished output. The verified source,
/// complete reconstructed stream and storage reconciliation authorize publication.
pub(super) fn coverage_mutation(source: ProjectionSourceDigest) -> Result<Mutation> {
    if source.head() == 0 {
        return Err(corrupt_message(
            "review directory coverage needs a positive head",
        ));
    }
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(BYTES)
        .map_err(|_| memory_error())?;
    payload.extend_from_slice(&encode(source));
    Ok(Mutation {
        resource_id: key(source.head())?,
        type_url: TYPE_URL.into(),
        schema_version: SCHEMA_VERSION,
        operation: MutationOperation::Put,
        payload,
    })
}

pub(super) fn key(head: u64) -> Result<ResourceId> {
    let mut key = String::new();
    key.try_reserve_exact(KEY_BYTES)
        .map_err(|_| memory_error())?;
    write!(key, "{KEY_PREFIX}{head:020}").expect("formatting into a String cannot fail");
    ResourceId::parse(key).map_err(storage_error)
}

fn domains_digest() -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.projection.domains.v4\0");
    hash.update(&domains_v3_digest());
    hash.update(&(format::TYPE_URL.len() as u32).to_le_bytes());
    hash.update(format::TYPE_URL.as_bytes());
    hash.update(&format::SCHEMA_VERSION.to_le_bytes());
    hash.update(b"status-created-at-identity;mvcc-delete-put.v1\0");
    *hash.finalize().as_bytes()
}

fn encode(source: ProjectionSourceDigest) -> [u8; BYTES] {
    let mut bytes = [0; BYTES];
    bytes[..8].copy_from_slice(b"CGOPCV04");
    bytes[8..10].copy_from_slice(&4_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&4_u16.to_le_bytes());
    bytes[12..20].copy_from_slice(&source.head().to_le_bytes());
    bytes[20..52].copy_from_slice(&domains_digest());
    bytes[52..CRC_OFFSET].copy_from_slice(&source.digest());
    let crc = checksum::hash(&bytes[..CRC_OFFSET]);
    bytes[CRC_OFFSET..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

#[cfg(test)]
mod tests;
