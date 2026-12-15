//! Checked heap shapes for an actual borrowed Catalog generation.
use std::mem::size_of;

use cognivium_common::Digest;
use cognivium_index_catalog::{GenerationArtifactEncryption, GenerationRecord};

use crate::engine::{Error, Result};

pub(in crate::engine) fn record_clone_bytes(record: &GenerationRecord) -> Result<usize> {
    let mut bytes = allocation(size_of::<GenerationRecord>())?;
    bytes = add(bytes, descriptor_heap_bytes(&record.descriptor)?)?;
    bytes = add(bytes, allocation(record.provider_config.len())?)?;
    if let Some(text) = &record.failure_code {
        bytes = add(bytes, string(text)?)?;
    }
    if let Some(artifact) = &record.artifact {
        bytes = add(bytes, digest(&artifact.manifest_digest)?)?;
        if let Some(encryption) = &artifact.encryption {
            bytes = add(
                bytes,
                allocation(size_of::<GenerationArtifactEncryption>())?,
            )?;
            bytes = add(bytes, digest(&encryption.encrypted_manifest_digest)?)?;
        }
    }
    Ok(bytes)
}

pub(in crate::engine) fn descriptor_heap_bytes(
    descriptor: &cognivium_index_api::IndexDescriptor,
) -> Result<usize> {
    let mut bytes = 0;
    for text in [descriptor.id.as_str(), descriptor.provider.as_str()] {
        bytes = add(bytes, string(text)?)?;
    }
    bytes = add(bytes, digest(&descriptor.config_digest)?)?;
    // One partially occupied BTree node per actual member bounds clone heap.
    bytes = add(
        bytes,
        mul(
            descriptor.capabilities.queries.len(),
            256 + size_of::<cognivium_index_api::QueryCapability>(),
        )?,
    )?;
    Ok(bytes)
}

pub(in crate::engine) fn same_record(a: &GenerationRecord, b: &GenerationRecord) -> bool {
    a.descriptor == b.descriptor
        && a.provider_config == b.provider_config
        && a.state == b.state
        && a.target_seq == b.target_seq
        && a.watermark == b.watermark
        && a.artifact == b.artifact
        && a.activated_at == b.activated_at
        && a.retired_at == b.retired_at
        && a.reclaimed_at == b.reclaimed_at
        && a.failure_code == b.failure_code
}

pub(in crate::engine) fn string(value: &str) -> Result<usize> {
    allocation(value.len())
}
pub(in crate::engine) fn digest(value: &Digest) -> Result<usize> {
    add(string(&value.algorithm)?, string(&value.value)?)
}
pub(in crate::engine) fn allocation(bytes: usize) -> Result<usize> {
    add(mul(bytes, 2)?, 64)
}
pub(in crate::engine) fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
pub(in crate::engine) fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
fn overflow() -> Error {
    Error::InvalidInput("encrypted index capture memory charge overflows".into())
}
