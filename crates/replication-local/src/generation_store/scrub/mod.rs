use std::{
    fmt,
    fs::File,
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget,
    stream_io::{DeadlineReader, blake3_read_exact},
};
use cognivium_integrity_tree::TreePageCacheConfig;
use cognivium_resource_governor::{IoClass, stream_io::GovernedReader};
use serde::Serialize;

use crate::{GenerationIntegrityRuntime, InstalledGeneration, error};

use super::{
    LocalGenerationReader,
    database_lease::DatabaseLease,
    file_identity::{FileIdentity, open_frozen, verify_frozen},
    integrity::{self, OpenedTree},
    load_generation_manifest,
};

mod cursor;
pub(super) mod storage;
#[cfg(test)]
mod tests;
use cursor::GenerationScrubCursor;
pub use cursor::GenerationScrubFileMode;
use storage::ScrubStorage;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationScrubConfig {
    pub maximum_payload_bytes_per_batch: u64,
    pub maximum_leaves_per_batch: u64,
    pub maximum_files_per_batch: u64,
    pub maximum_sidecar_bytes_per_open: u64,
    pub page_cache: TreePageCacheConfig,
}

impl Default for GenerationScrubConfig {
    fn default() -> Self {
        Self {
            maximum_payload_bytes_per_batch: 64 * 1024 * 1024,
            maximum_leaves_per_batch: 1024,
            maximum_files_per_batch: 1,
            maximum_sidecar_bytes_per_open: 64 * 1024 * 1024,
            page_cache: TreePageCacheConfig::default(),
        }
    }
}

impl GenerationScrubConfig {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_payload_bytes_per_batch == 0
            || self.maximum_leaves_per_batch == 0
            || self.maximum_files_per_batch != 1
            || self.maximum_sidecar_bytes_per_open == 0
            || self.page_cache.validate().is_err()
        {
            return Err(error(
                "REPLICA_SCRUB_CONFIG",
                "generation scrub payload, leaf and sidecar limits must be nonzero and the v1 batch must contain exactly one file unit",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GenerationScrubBatchReceipt {
    pub generation_name: String,
    pub generation_digest: Digest,
    pub cycle: u64,
    pub cursor_revision: u64,
    pub file_ordinal: u64,
    pub relative_path: String,
    pub file_mode: GenerationScrubFileMode,
    pub first_leaf: Option<u64>,
    pub end_leaf: Option<u64>,
    pub payload_bytes_read: u64,
    pub sidecar_bytes_opened: u64,
    pub governed_data_operations: u64,
    pub governed_metadata_operations: u64,
    pub governed_completed_bytes: u64,
    pub file_completed: bool,
    pub cycle_completed: bool,
    pub next_file_ordinal: u64,
    pub next_leaf: u64,
    pub completed_files: u64,
    pub verified_payload_bytes: u64,
    pub wall_micros: u64,
}

/// A single-writer progressive scrub session bound to one immutable
/// generation. The resident tree is retained across batches for the current
/// file so repeated batches do not reread the sidecar.
pub struct GenerationScrubSession {
    generation: InstalledGeneration,
    governor: cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
    scrub_config: GenerationScrubConfig,
    integrity_runtime: Option<GenerationIntegrityRuntime>,
    storage: ScrubStorage,
    cursor: GenerationScrubCursor,
    resident_tree: Option<ResidentTree>,
    resident_payload: Option<ResidentPayload>,
    _database_lease: DatabaseLease,
    _control_memory: MemoryReservation,
}

impl fmt::Debug for GenerationScrubSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GenerationScrubSession")
            .field("generation", &self.generation.manifest.generation_digest)
            .field("scrub_config", &self.scrub_config)
            .field("cursor", &self.cursor)
            .field("resident_tree", &self.resident_tree.is_some())
            .field("resident_payload", &self.resident_payload.is_some())
            .finish_non_exhaustive()
    }
}

struct ResidentTree {
    ordinal: u64,
    opened: OpenedTree,
}

struct ResidentPayload {
    ordinal: u64,
    path: std::path::PathBuf,
    file: File,
    identity: FileIdentity,
}

impl LocalGenerationReader {
    pub fn begin_progressive_scrub(
        self: &Arc<Self>,
        expected_generation_name: &str,
        expected_generation_digest: &Digest,
        scrub_config: GenerationScrubConfig,
        control_memory: SharedMemoryBudget,
    ) -> Result<GenerationScrubSession> {
        begin(
            self,
            expected_generation_name,
            expected_generation_digest,
            scrub_config,
            control_memory,
            self.integrity_runtime.clone(),
        )
    }

    /// Starts a scrub with a caller-owned integrity runtime. Online services
    /// use this entry point to isolate scrub tree memory from activation and
    /// installation memory while retaining the injected algorithm registry.
    pub fn begin_progressive_scrub_with_runtime(
        self: &Arc<Self>,
        expected_generation_name: &str,
        expected_generation_digest: &Digest,
        scrub_config: GenerationScrubConfig,
        control_memory: SharedMemoryBudget,
        integrity_runtime: GenerationIntegrityRuntime,
    ) -> Result<GenerationScrubSession> {
        begin(
            self,
            expected_generation_name,
            expected_generation_digest,
            scrub_config,
            control_memory,
            Some(integrity_runtime),
        )
    }
}

fn begin(
    reader: &Arc<LocalGenerationReader>,
    expected_generation_name: &str,
    expected_generation_digest: &Digest,
    scrub_config: GenerationScrubConfig,
    control_memory: SharedMemoryBudget,
    integrity_runtime: Option<GenerationIntegrityRuntime>,
) -> Result<GenerationScrubSession> {
    let scrub_config = scrub_config.validate()?;
    let generation = load_generation_manifest(
        &reader.generations,
        expected_generation_name,
        &reader.governor,
        reader.context,
        reader.config,
    )?;
    if &generation.manifest.generation_digest != expected_generation_digest {
        return Err(error(
            "REPLICA_SCRUB_GENERATION_CHANGED",
            "scrub generation digest differs from the active service generation",
        ));
    }
    let _database_lease = DatabaseLease::acquire_shared(
        &generation.path.join("database/LOCK"),
        &reader.governor,
        reader.context,
    )?;
    let control_bytes = reader.config.control_state_memory_upper_bound()?;
    let control_reservation = control_memory.reserve(control_bytes)?;
    let storage = ScrubStorage::open_or_create(
        &reader.root,
        reader.governor.clone(),
        reader.context,
        reader.config,
        reader.scrub_hooks.clone(),
    )?;
    let now = now_millis()?;
    let cursor = match storage.load()? {
        Some(cursor) => {
            cursor.validate_envelope()?;
            if cursor.generation_name == expected_generation_name
                && &cursor.generation_digest == expected_generation_digest
            {
                cursor.validate(&generation.manifest)?;
                cursor
            } else {
                let cursor = GenerationScrubCursor::initial(
                    expected_generation_name.to_owned(),
                    &generation.manifest,
                    now,
                )?;
                storage.publish(&cursor)?;
                cursor
            }
        }
        None => {
            let cursor = GenerationScrubCursor::initial(
                expected_generation_name.to_owned(),
                &generation.manifest,
                now,
            )?;
            storage.publish(&cursor)?;
            cursor
        }
    };
    Ok(GenerationScrubSession {
        generation,
        governor: reader.governor.clone(),
        context: reader.context,
        scrub_config,
        integrity_runtime,
        storage,
        cursor,
        resident_tree: None,
        resident_payload: None,
        _database_lease,
        _control_memory: control_reservation,
    })
}

impl GenerationScrubSession {
    pub fn run_batch(&mut self, deadline: Deadline) -> Result<GenerationScrubBatchReceipt> {
        deadline.check()?;
        self.cursor.validate(&self.generation.manifest)?;
        let started = Instant::now();
        let before = self.governor.snapshot()?;
        let file_ordinal = self.cursor.file_ordinal;
        let relative_path = self.cursor.relative_path.clone();
        let file_mode = self.cursor.file_mode.clone();
        let cycle = self.cursor.cycle;
        let (advance, first_leaf, end_leaf, payload_bytes, sidecar_bytes) = match file_mode.clone()
        {
            GenerationScrubFileMode::Flat => {
                if self.cursor.file_bytes > self.scrub_config.maximum_payload_bytes_per_batch {
                    return Err(error(
                        "REPLICA_SCRUB_FLAT_UNIT_TOO_LARGE",
                        "flat generation member exceeds the scrub batch byte limit",
                    ));
                }
                let verified = self.cursor.file_bytes;
                let path = self.generation.path.join(&relative_path);
                let (file, identity) =
                    open_frozen(&path, self.cursor.file_bytes, &self.governor, self.context)?;
                let reader = GovernedReader::new(file, self.governor.clone(), self.context);
                let mut reader = DeadlineReader::new(reader, deadline);
                let digest = blake3_read_exact(&mut reader, self.cursor.file_bytes)
                    .map_err(crate::io_error)?;
                let file = reader.into_inner().into_inner();
                verify_frozen(&path, &file, identity, &self.governor, self.context)?;
                deadline.check()?;
                let mut next = self.cursor.clone();
                let advance =
                    next.advance_flat(&self.generation.manifest, &digest, now_millis()?)?;
                self.storage.publish(&next)?;
                self.cursor = next;
                self.resident_tree = None;
                self.resident_payload = None;
                (advance, None, None, verified, 0)
            }
            GenerationScrubFileMode::Merkle {
                leaf_bytes,
                leaf_count,
                ..
            } => {
                let sidecar_bytes = self.ensure_resident_tree(file_ordinal, deadline)?;
                self.ensure_resident_payload(file_ordinal, deadline)?;
                let first = self.cursor.next_leaf;
                let (end, maximum_bytes) = leaf_batch_end(
                    first,
                    leaf_count,
                    leaf_bytes,
                    self.cursor.file_bytes,
                    self.scrub_config.maximum_leaves_per_batch,
                    self.scrub_config.maximum_payload_bytes_per_batch,
                )?;
                let resident = self
                    .resident_payload
                    .as_mut()
                    .ok_or_else(|| error("REPLICA_SCRUB_STATE", "resident payload is absent"))?;
                verify_frozen(
                    &resident.path,
                    &resident.file,
                    resident.identity,
                    &self.governor,
                    self.context,
                )?;
                let payload =
                    GovernedReader::new(&mut resident.file, self.governor.clone(), self.context);
                let mut payload = DeadlineReader::new(payload, deadline);
                let proof = self
                    .resident_tree
                    .as_ref()
                    .ok_or_else(|| error("REPLICA_SCRUB_STATE", "resident tree is absent"))?
                    .opened
                    .index
                    .verify_leaf_range_with_deadline(
                        &mut payload,
                        first..end,
                        maximum_bytes,
                        deadline,
                    )
                    .map_err(map_integrity_error)?;
                let _ = payload.into_inner().into_inner();
                verify_frozen(
                    &resident.path,
                    &resident.file,
                    resident.identity,
                    &self.governor,
                    self.context,
                )?;
                deadline.check()?;
                let verified = proof.verified_bytes;
                let mut next = self.cursor.clone();
                let advance =
                    next.advance_merkle(&self.generation.manifest, &proof, now_millis()?)?;
                self.storage.publish(&next)?;
                self.cursor = next;
                if advance.file_completed {
                    self.resident_tree = None;
                    self.resident_payload = None;
                }
                (advance, Some(first), Some(end), verified, sidecar_bytes)
            }
        };
        let after = self.governor.snapshot()?;
        let before_class = &before.classes[&IoClass::Maintenance];
        let after_class = &after.classes[&IoClass::Maintenance];
        let wall_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        Ok(GenerationScrubBatchReceipt {
            generation_name: self.cursor.generation_name.clone(),
            generation_digest: self.cursor.generation_digest.clone(),
            cycle,
            cursor_revision: self.cursor.revision,
            file_ordinal,
            relative_path,
            file_mode,
            first_leaf,
            end_leaf,
            payload_bytes_read: payload_bytes,
            sidecar_bytes_opened: sidecar_bytes,
            governed_data_operations: after_class
                .data_admitted_total
                .saturating_sub(before_class.data_admitted_total),
            governed_metadata_operations: after_class
                .metadata_admitted_total
                .saturating_sub(before_class.metadata_admitted_total),
            governed_completed_bytes: after_class
                .completed_bytes_total
                .saturating_sub(before_class.completed_bytes_total),
            file_completed: advance.file_completed,
            cycle_completed: advance.cycle_completed,
            next_file_ordinal: self.cursor.file_ordinal,
            next_leaf: self.cursor.next_leaf,
            completed_files: self.cursor.completed_files,
            verified_payload_bytes: self.cursor.verified_payload_bytes,
            wall_micros,
        })
    }

    fn ensure_resident_tree(&mut self, ordinal: u64, deadline: Deadline) -> Result<u64> {
        if self
            .resident_tree
            .as_ref()
            .is_some_and(|tree| tree.ordinal == ordinal)
        {
            return Ok(0);
        }
        self.resident_tree = None;
        let index = usize::try_from(ordinal)
            .map_err(|_| error("REPLICA_SCRUB_LIMIT", "scrub ordinal exceeds usize"))?;
        let file = self
            .generation
            .manifest
            .files
            .get(index)
            .ok_or_else(|| error("REPLICA_SCRUB_STATE", "scrub file is absent"))?;
        let envelope = file
            .merkle
            .as_ref()
            .ok_or_else(|| error("REPLICA_SCRUB_STATE", "scrub file has no Merkle tree"))?;
        let sidecar_bytes = envelope.sidecar_bytes;
        if sidecar_bytes > self.scrub_config.maximum_sidecar_bytes_per_open {
            return Err(error(
                "REPLICA_SCRUB_SIDECAR_TOO_LARGE",
                "generation scrub sidecar exceeds its per-open byte limit",
            ));
        }
        let opened = integrity::open_tree_paged_with_deadline(
            &self.generation.path,
            index,
            envelope,
            self.integrity_runtime.as_ref(),
            &self.governor,
            self.context,
            self.scrub_config.page_cache,
            deadline,
        )?;
        self.resident_tree = Some(ResidentTree { ordinal, opened });
        Ok(sidecar_bytes)
    }

    fn ensure_resident_payload(&mut self, ordinal: u64, deadline: Deadline) -> Result<()> {
        if self
            .resident_payload
            .as_ref()
            .is_some_and(|payload| payload.ordinal == ordinal)
        {
            return Ok(());
        }
        deadline.check()?;
        self.resident_payload = None;
        let path = self.generation.path.join(&self.cursor.relative_path);
        let (file, identity) =
            open_frozen(&path, self.cursor.file_bytes, &self.governor, self.context)?;
        deadline.check()?;
        self.resident_payload = Some(ResidentPayload {
            ordinal,
            path,
            file,
            identity,
        });
        Ok(())
    }
}

fn leaf_batch_end(
    first: u64,
    leaf_count: u64,
    leaf_bytes: u32,
    payload_bytes: u64,
    maximum_leaves: u64,
    maximum_bytes: u64,
) -> Result<(u64, u64)> {
    if first >= leaf_count {
        return Err(error(
            "REPLICA_SCRUB_STATE",
            "scrub leaf cursor is outside the file",
        ));
    }
    let mut end = first;
    let mut bytes = 0_u64;
    while end < leaf_count && end - first < maximum_leaves {
        let offset = end
            .checked_mul(u64::from(leaf_bytes))
            .ok_or_else(|| error("REPLICA_SCRUB_LIMIT", "scrub leaf offset overflows"))?;
        let length = payload_bytes
            .saturating_sub(offset)
            .min(u64::from(leaf_bytes));
        let next = bytes
            .checked_add(length)
            .ok_or_else(|| error("REPLICA_SCRUB_LIMIT", "scrub batch bytes overflow"))?;
        if next > maximum_bytes {
            break;
        }
        bytes = next;
        end += 1;
    }
    if end == first {
        return Err(error(
            "REPLICA_SCRUB_BATCH_TOO_SMALL",
            "scrub batch cannot admit the next Merkle leaf",
        ));
    }
    Ok((end, bytes))
}

fn now_millis() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| {
            error(
                "REPLICA_SCRUB_CLOCK",
                "system time is before the Unix epoch",
            )
        })?
        .as_millis();
    u64::try_from(millis).map_err(|_| {
        error(
            "REPLICA_SCRUB_CLOCK",
            "system time exceeds u64 milliseconds",
        )
    })
}

fn map_integrity_error(value: cognivium_common::StableError) -> cognivium_common::StableError {
    match value.code.as_str() {
        "MEMORY_BUDGET_EXCEEDED" | "MEMORY_SIZE_OVERFLOW" | "DEADLINE_EXCEEDED" => value,
        "INTEGRITY_TREE_IO" => error("REPLICATION_IO", value.message),
        "INTEGRITY_TREE_LIMIT" => error("REPLICA_SCRUB_LIMIT", value.message),
        "INTEGRITY_TREE_ALGORITHM_UNAVAILABLE" => value,
        _ => crate::corrupt(format!("generation progressive scrub failed: {value}")),
    }
}
