use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
#[cfg(test)]
use cognivium_common::MemoryUsage;
use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, StableError};
use cognivium_replication_api::{
    MAX_REPLICATION_PAGE_BYTES, PackageSource, ReplicationBatch, ReplicationCodec,
};
use cognivium_replication_local::LocalReplicationConfig;
use serde::Serialize;

use super::*;

const OWNER_POLICY_BYTES: usize = 256;
const ALLOCATION_MULTIPLIER: usize = 2;
const REPAIR_EXTENT_APPLICATION_MEMORY_BYTES: usize = 4 * 64 * 1024;

#[derive(Debug, Clone)]
pub(super) struct ReplicationTransferMemory {
    budget: SharedMemoryBudget,
    concurrency: Arc<TransferConcurrency>,
    manifest_reservation_bytes: usize,
}

struct TransferBufferOwner {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
    _permit: TransferPermit,
}

#[derive(Debug)]
struct TransferConcurrency {
    active: AtomicUsize,
    limit: usize,
}

#[derive(Debug)]
struct TransferPermit {
    concurrency: Arc<TransferConcurrency>,
}

#[derive(Debug)]
pub(crate) struct ReplicationRepairTransferPermit {
    _reservation: MemoryReservation,
    _permit: TransferPermit,
}

impl Drop for TransferPermit {
    fn drop(&mut self) {
        self.concurrency.active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl AsRef<[u8]> for TransferBufferOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug)]
pub(crate) struct ReplicationManifestTransfer {
    pub(crate) bytes: Bytes,
    pub(crate) package_digest: Digest,
    pub(crate) term: u64,
}

#[derive(Debug)]
pub(crate) struct ReplicationRepairManifestTransfer {
    pub(crate) bytes: Bytes,
    pub(crate) body_digest: Digest,
    pub(crate) generation_digest: Digest,
    pub(crate) receiver_state_digest: Digest,
}

#[derive(Debug)]
pub(crate) struct ReplicationPageTransfer {
    pub(crate) bytes: Bytes,
    pub(crate) package_digest: Digest,
    pub(crate) term: u64,
    pub(crate) ordinal: u32,
    pub(crate) encoded_bytes: u32,
    pub(crate) decoded_bytes: u32,
    pub(crate) codec: ReplicationCodec,
    pub(crate) decoded_crc32: u32,
}

impl ReplicationTransferMemory {
    pub(super) fn new(
        budget: SharedMemoryBudget,
        max_concurrent_requests: usize,
        max_manifest_bytes: u64,
    ) -> std::result::Result<Self, StableError> {
        let manifest_bytes = usize::try_from(max_manifest_bytes).map_err(|_| {
            StableError::new(
                "REPLICATION_CONFIG",
                "replication manifest limit exceeds the address space",
            )
        })?;
        Ok(Self {
            budget,
            concurrency: Arc::new(TransferConcurrency {
                active: AtomicUsize::new(0),
                limit: max_concurrent_requests,
            }),
            manifest_reservation_bytes: allocation_upper_bound_stable(manifest_bytes)?,
        })
    }

    fn admit(&self) -> Result<TransferPermit> {
        self.concurrency
            .active
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                active
                    .checked_add(1)
                    .filter(|next| *next <= self.concurrency.limit)
            })
            .map_err(|_| Error::Backpressure {
                code: "REPLICATION_TRANSFER_CONCURRENCY".into(),
                message: "replication transfer concurrency limit is exhausted".into(),
            })?;
        Ok(TransferPermit {
            concurrency: self.concurrency.clone(),
        })
    }

    fn admit_manifest(&self) -> Result<(TransferPermit, MemoryReservation)> {
        let permit = self.admit()?;
        let reservation = self
            .budget
            .reserve(self.manifest_reservation_bytes)
            .map_err(memory_error)?;
        Ok((permit, reservation))
    }

    fn admit_repair_extent(&self) -> Result<ReplicationRepairTransferPermit> {
        let permit = self.admit()?;
        let reservation = self
            .budget
            .reserve(REPAIR_EXTENT_APPLICATION_MEMORY_BYTES)
            .map_err(memory_error)?;
        Ok(ReplicationRepairTransferPermit {
            _reservation: reservation,
            _permit: permit,
        })
    }

    fn encode_json(
        &self,
        value: &impl Serialize,
        permit: TransferPermit,
        reservation: MemoryReservation,
    ) -> Result<Bytes> {
        let encoded = encoded_len(value)?;
        let upper = allocation_upper_bound(encoded)?;
        if upper > reservation.bytes() {
            return Err(contract_error(
                "replication manifest exceeded its configured memory bound",
            ));
        }
        let mut bytes = allocate_zeroed(encoded)?;
        ensure_capacity_within(bytes.capacity(), upper)?;
        let mut writer = FixedSliceWriter::new(&mut bytes);
        serde_json::to_writer(&mut writer, value).map_err(|error| {
            if writer.overflowed {
                contract_error("replication manifest exceeded its counted length")
            } else {
                Error::Serialization(error)
            }
        })?;
        if writer.position != encoded {
            return Err(contract_error(
                "replication manifest did not reproduce its counted length",
            ));
        }
        finish_owner(bytes, reservation, permit)
    }

    fn read_page(
        &self,
        packages: &LocalPackageStore,
        batch: &ReplicationBatch,
        ordinal: u32,
        permit: TransferPermit,
    ) -> Result<Bytes> {
        let page = batch
            .pages
            .get(ordinal as usize)
            .filter(|page| page.ordinal == ordinal)
            .ok_or(Error::NotFound)?;
        let encoded = usize::try_from(page.encoded_bytes).map_err(|_| {
            Error::InvalidInput("replication page size exceeds the address space".into())
        })?;
        let upper = allocation_upper_bound(encoded)?;
        let reservation = self.budget.reserve(upper).map_err(memory_error)?;
        let mut bytes = allocate_zeroed(encoded)?;
        ensure_capacity_within(bytes.capacity(), upper)?;
        let read = packages
            .read_page(&batch.package_digest, ordinal, &mut bytes)
            .map_err(replication_error)?;
        if read != encoded {
            return Err(corrupt_message(
                "replication page read returned an unexpected encoded length",
            ));
        }
        finish_owner(bytes, reservation, permit)
    }

    #[cfg(test)]
    pub(super) fn usage(&self) -> MemoryUsage {
        self.budget.usage()
    }

    #[cfg(test)]
    pub(super) fn active_requests(&self) -> usize {
        self.concurrency.active.load(Ordering::Relaxed)
    }
}

impl Database {
    pub(crate) fn current_repair_manifest_transfer(
        &self,
    ) -> Result<ReplicationRepairManifestTransfer> {
        let (permit, reservation) = self.replication.transfer_memory.admit_manifest()?;
        let manifest = self.current_repair_generation_manifest()?;
        let generation_digest = manifest.generation_digest.clone();
        let receiver_state_digest = manifest.receiver_state_digest.clone();
        let bytes = self
            .replication
            .transfer_memory
            .encode_json(&manifest, permit, reservation)?;
        let body_digest = Digest::blake3(bytes.as_ref());
        Ok(ReplicationRepairManifestTransfer {
            bytes,
            body_digest,
            generation_digest,
            receiver_state_digest,
        })
    }

    pub(crate) fn admit_repair_extent_transfer(&self) -> Result<ReplicationRepairTransferPermit> {
        self.replication.transfer_memory.admit_repair_extent()
    }

    pub(crate) fn replication_next_package_transfer(
        &self,
        after_commit_seq: u64,
    ) -> Result<Option<ReplicationManifestTransfer>> {
        let (permit, reservation) = self.replication.transfer_memory.admit_manifest()?;
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let source = source.as_ref().ok_or_else(not_configured)?;
        let state = source.control.state().map_err(replication_error)?;
        let Some(batch) = source
            .packages
            .next_batch(after_commit_seq)
            .map_err(replication_error)?
        else {
            return Ok(None);
        };
        validate_transfer_identity(&state, &batch)?;
        let package_digest = batch.package_digest.clone();
        let term = batch.term;
        let bytes = self
            .replication
            .transfer_memory
            .encode_json(&batch, permit, reservation)?;
        Ok(Some(ReplicationManifestTransfer {
            bytes,
            package_digest,
            term,
        }))
    }

    pub(crate) fn replication_page_transfer(
        &self,
        package_digest: Digest,
        ordinal: u32,
    ) -> Result<ReplicationPageTransfer> {
        let permit = self.replication.transfer_memory.admit()?;
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let source = source.as_ref().ok_or_else(not_configured)?;
        let state = source.control.state().map_err(replication_error)?;
        let batch = source
            .packages
            .manifest(&package_digest)
            .map_err(replication_error)?;
        validate_transfer_identity(&state, &batch)?;
        let page = batch
            .pages
            .get(ordinal as usize)
            .filter(|page| page.ordinal == ordinal)
            .cloned()
            .ok_or(Error::NotFound)?;
        let bytes = self.replication.transfer_memory.read_page(
            &source.packages,
            &batch,
            ordinal,
            permit,
        )?;
        Ok(ReplicationPageTransfer {
            bytes,
            package_digest: batch.package_digest,
            term: batch.term,
            ordinal,
            encoded_bytes: page.encoded_bytes,
            decoded_bytes: page.decoded_bytes,
            codec: page.codec,
            decoded_crc32: page.decoded_crc32,
        })
    }

    #[cfg(test)]
    pub(super) fn replication_transfer_memory_usage(&self) -> MemoryUsage {
        self.replication.transfer_memory.usage()
    }

    #[cfg(test)]
    pub(super) fn replication_transfer_active_requests(&self) -> usize {
        self.replication.transfer_memory.active_requests()
    }
}

pub(super) fn minimum_transfer_memory_bytes(
    config: LocalReplicationConfig,
) -> std::result::Result<usize, StableError> {
    let manifest = usize::try_from(config.max_manifest_bytes).map_err(|_| {
        StableError::new(
            "REPLICATION_CONFIG",
            "replication manifest limit exceeds the address space",
        )
    })?;
    Ok(allocation_upper_bound_stable(manifest)?
        .max(allocation_upper_bound_stable(
            MAX_REPLICATION_PAGE_BYTES as usize,
        )?)
        .max(REPAIR_EXTENT_APPLICATION_MEMORY_BYTES))
}

fn validate_transfer_identity(state: &SourceStateHandle, batch: &ReplicationBatch) -> Result<()> {
    if batch.lineage_id != state.seed.lineage_id
        || batch.source_id != state.source_id
        || batch.term != state.term
        || batch.seed_digest != state.seed.canonical_digest()
        || batch.last_commit_seq > state.exported_head
    {
        return Err(corrupt_message(
            "replication transfer package disagrees with current source identity",
        ));
    }
    Ok(())
}

fn allocate_zeroed(length: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| memory_allocation_error())?;
    bytes.resize(length, 0);
    Ok(bytes)
}

fn finish_owner(
    bytes: Vec<u8>,
    mut reservation: MemoryReservation,
    permit: TransferPermit,
) -> Result<Bytes> {
    let retained = bytes
        .capacity()
        .checked_add(OWNER_POLICY_BYTES)
        .ok_or_else(memory_size_error)?;
    reservation
        .shrink(reservation.bytes() - retained)
        .map_err(memory_contract_error)?;
    Ok(Bytes::from_owner(TransferBufferOwner {
        bytes,
        _reservation: reservation,
        _permit: permit,
    }))
}

fn ensure_capacity_within(capacity: usize, upper: usize) -> Result<()> {
    if capacity > upper.saturating_sub(OWNER_POLICY_BYTES) {
        Err(contract_error(
            "replication transfer allocation exceeded its admitted upper bound",
        ))
    } else {
        Ok(())
    }
}

fn allocation_upper_bound(encoded: usize) -> Result<usize> {
    allocation_upper_bound_stable(encoded).map_err(memory_error)
}

fn allocation_upper_bound_stable(encoded: usize) -> std::result::Result<usize, StableError> {
    encoded
        .checked_mul(ALLOCATION_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(OWNER_POLICY_BYTES))
        .ok_or_else(|| {
            StableError::new(
                "REPLICATION_TRANSFER_MEMORY",
                "replication transfer allocation exceeds address space",
            )
        })
}

fn encoded_len(value: &impl Serialize) -> Result<usize> {
    let mut writer = CountingWriter::default();
    serde_json::to_writer(&mut writer, value).map_err(Error::Serialization)?;
    Ok(writer.bytes)
}

#[derive(Default)]
struct CountingWriter {
    bytes: usize,
}

impl io::Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("replication manifest length overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct FixedSliceWriter<'a> {
    bytes: &'a mut [u8],
    position: usize,
    overflowed: bool,
}

impl<'a> FixedSliceWriter<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            bytes,
            position: 0,
            overflowed: false,
        }
    }
}

impl io::Write for FixedSliceWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let Some(end) = self.position.checked_add(buffer.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("replication manifest position overflow"));
        };
        let Some(destination) = self.bytes.get_mut(self.position..end) else {
            self.overflowed = true;
            return Err(io::Error::other(
                "replication manifest exceeded fixed buffer",
            ));
        };
        destination.copy_from_slice(buffer);
        self.position = end;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "REPLICATION_TRANSFER_MEMORY".into(),
        message: error.message,
    }
}

fn memory_allocation_error() -> Error {
    Error::Backpressure {
        code: "REPLICATION_TRANSFER_MEMORY".into(),
        message: "replication transfer allocation could not be reserved".into(),
    }
}

fn memory_size_error() -> Error {
    Error::Backpressure {
        code: "REPLICATION_TRANSFER_MEMORY".into(),
        message: "replication transfer allocation exceeds address space".into(),
    }
}

fn memory_contract_error(error: StableError) -> Error {
    contract_error(&format!(
        "replication transfer reservation failed: {}",
        error.message
    ))
}

fn contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
