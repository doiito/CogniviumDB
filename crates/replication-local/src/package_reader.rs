use cognivium_common::{Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_replication_api::{PackageSource, ReplicationBatch};

use crate::{
    codec::{PageDecoder, builtin_decoder_memory_upper_bound},
    error,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifiedPackageReceipt {
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub encoded_bytes: u64,
}

/// Encoded buffer plus decoder output/session upper bound for one package.
pub fn package_reader_memory_upper_bound(batch: &ReplicationBatch) -> Result<usize> {
    let encoded = batch
        .pages
        .iter()
        .map(|page| page.encoded_bytes as usize)
        .max()
        .ok_or_else(|| package_error("replication package has no pages"))?;
    encoded
        .checked_add(builtin_decoder_memory_upper_bound(batch)?)
        .ok_or_else(|| package_error("replication package reader memory bound overflows"))
}

/// Fully verify one immutable Raw package with one reusable, parent-governed
/// page buffer before returning a coverage receipt.
pub fn visit_verified_raw_package(
    source: &dyn PackageSource,
    batch: &ReplicationBatch,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<VerifiedPackageReceipt> {
    if batch
        .pages
        .iter()
        .any(|page| page.codec != cognivium_replication_api::ReplicationCodec::Raw)
    {
        return Err(error(
            "REPLICATION_CODEC_UNAVAILABLE",
            "raw package visitor does not accept compressed pages",
        ));
    }
    visit_verified_package(source, batch, memory, deadline, visitor)
}

/// Fully verify an immutable package with one reusable encoded buffer and a
/// pre-admitted decoder. The callback only observes decoded canonical records.
pub fn visit_verified_package(
    source: &dyn PackageSource,
    batch: &ReplicationBatch,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<VerifiedPackageReceipt> {
    deadline.check()?;
    batch.validate()?;
    let maximum_page = batch
        .pages
        .iter()
        .map(|page| page.encoded_bytes as usize)
        .max()
        .ok_or_else(|| package_error("replication package has no pages"))?;
    let reservation = memory.reserve(maximum_page)?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(maximum_page)
        .map_err(|_| package_error("replication page buffer allocation failed"))?;
    buffer.resize(maximum_page, 0);
    let decoder = PageDecoder::with_builtins(batch, memory)?;
    visit_with_buffer(
        source,
        batch,
        deadline,
        &mut visitor,
        &mut buffer,
        reservation,
        decoder,
    )
}

fn visit_with_buffer(
    source: &dyn PackageSource,
    batch: &ReplicationBatch,
    deadline: Deadline,
    visitor: &mut impl FnMut(u64, &[u8]) -> Result<()>,
    buffer: &mut [u8],
    _memory: MemoryReservation,
    mut decoder: PageDecoder,
) -> Result<VerifiedPackageReceipt> {
    let mut payload_hasher = blake3::Hasher::new();
    let mut record_count = 0_u64;
    let mut encoded_bytes = 0_u64;
    for page in &batch.pages {
        deadline.check()?;
        let expected = page.encoded_bytes as usize;
        let read =
            source.read_page(&batch.package_digest, page.ordinal, &mut buffer[..expected])?;
        if read != expected {
            return Err(package_error(
                "replication package source returned a short page",
            ));
        }
        let encoded = &buffer[..read];
        payload_hasher.update(encoded);
        encoded_bytes = encoded_bytes
            .checked_add(read as u64)
            .ok_or_else(|| package_error("replication package bytes overflow"))?;
        decoder.visit(page, encoded, &mut |commit_seq, payload| {
            deadline.check()?;
            visitor(commit_seq, payload)?;
            record_count = record_count
                .checked_add(1)
                .ok_or_else(|| package_error("replication package record count overflows"))?;
            Ok(())
        })?;
    }
    let payload_digest = Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes());
    if record_count != batch.record_count
        || encoded_bytes != batch.payload_bytes
        || payload_digest != batch.payload_digest
    {
        return Err(package_error(
            "replication package coverage or payload digest differs",
        ));
    }
    Ok(VerifiedPackageReceipt {
        first_commit_seq: batch.first_commit_seq,
        last_commit_seq: batch.last_commit_seq,
        record_count,
        encoded_bytes,
    })
}

fn package_error(message: impl Into<String>) -> cognivium_common::StableError {
    error("REPLICATION_PACKAGE_CORRUPT", message)
}
