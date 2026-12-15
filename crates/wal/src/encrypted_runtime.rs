//! Long-lived WAL v4 owner. Its caller keeps the database root lock for the
//! entire lifetime; Engine integration will supply that lease.

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

use crate::{
    RecoveredFrame, WalCommitRange, WalConfig, WalRecoveryMemory, WalRetentionAnchor,
    encrypted_manifest::{Digest32, EncryptedManifest, SettlementCheckpoint},
    encrypted_manifest_files::EncryptedManifestFiles,
    encrypted_recovery::{self, EncryptedRecoveryResources},
    encrypted_root_policy::{MAX_HISTORICAL_KEY_IDS, TrustedEncryptedRoot},
    encrypted_segment_files::{
        CurrentSegmentWriter, EncryptedSegmentFiles, ReplacementTransition, RestartCoverage,
        SegmentSeed,
    },
    faults::Hooks,
    model::{corrupt, limit},
    namespace::{self, WalNamespaceCounters},
};

mod append;
pub use append::RotatedEncryptedWalAppend;
mod backup_snapshot;
mod control_version;
pub use backup_snapshot::{
    AuthenticatedEncryptedWalBackupSnapshot, EncryptedWalBackupFile, EncryptedWalBackupFileName,
    EncryptedWalBackupSnapshot,
};
pub use control_version::{AuthenticatedEncryptedWalControlVersion, EncryptedWalControlVersion};
mod history_lease;
pub use history_lease::EncryptedWalHistoryLease;
mod retention_plan;
pub use retention_plan::{
    EncryptedWalRetentionPlan, EncryptedWalRetentionPlanMode,
    EncryptedWalRetentionPublicationRequest, EncryptedWalRetirement,
    PreparedEncryptedWalRetentionPublication,
};
use retention_plan::{new_owner_nonce, require_settled_retention};
mod prepared_freeze;
pub use prepared_freeze::{
    AuthenticatedEncryptedWalFreeze, EncryptedWalFreezeRequest, PreparedEncryptedWalFreeze,
};

pub struct OwnedEncryptedRoot {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub key_id: String,
    pub historical_key_ids: Vec<String>,
}

impl fmt::Debug for OwnedEncryptedRoot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OwnedEncryptedRoot")
            .field("database_id", &self.database_id)
            .field("security_domain", &self.security_domain)
            .finish_non_exhaustive()
    }
}

impl OwnedEncryptedRoot {
    fn historical_refs(&self) -> Result<Vec<&str>> {
        if self.historical_key_ids.len() > MAX_HISTORICAL_KEY_IDS {
            return Err(corrupt("encrypted WAL historical key policy is invalid"));
        }
        let mut refs = Vec::new();
        refs.try_reserve_exact(self.historical_key_ids.len())
            .map_err(|_| {
                StableError::new(
                    "MEMORY_ALLOCATION_FAILED",
                    "encrypted WAL key policy allocation failed",
                )
            })?;
        refs.extend(self.historical_key_ids.iter().map(String::as_str));
        Ok(refs)
    }

    fn borrowed<'a>(&'a self, history: &'a [&'a str]) -> TrustedEncryptedRoot<'a> {
        TrustedEncryptedRoot {
            database_id: self.database_id,
            security_domain: self.security_domain,
            key_id: &self.key_id,
            historical_key_ids: history,
        }
    }
}

pub struct EncryptedWalResources {
    pub config: WalConfig,
    pub governor: DeviceIoGovernor,
    pub memory: WalRecoveryMemory,
    pub provider: Arc<dyn KeyProvider>,
    pub root: OwnedEncryptedRoot,
}

/// Engine-generated cumulative replay proof for the currently authenticated
/// unresolved ranges. This does not mean the client received an acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncryptedWalSettlementProof {
    pub covered_range_count: u64,
    pub covered_head: u64,
    pub record_count: u64,
    pub replay_digest: [u8; 32],
}

impl fmt::Debug for EncryptedWalResources {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalResources")
            .field("config", &self.config)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

pub struct EncryptedWalRuntime {
    database_dir: PathBuf,
    resources: EncryptedWalResources,
    manifest: EncryptedManifest,
    current: Option<CurrentSegmentWriter>,
    head: u64,
    hooks: Hooks,
    failed: bool,
    owner_nonce: [u8; 16],
    reserved_retention_epoch: u64,
    history_pins: Option<Arc<history_lease::HistoryPins>>,
}

/// Historical-key dependencies selected by the authenticated writable WAL
/// manifest. Each segment identity owns both a segment and a witness object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncryptedWalKeyDependencySnapshot {
    pub historical_objects: u64,
}

impl EncryptedWalKeyDependencySnapshot {
    pub const fn retirement_ready(self) -> bool {
        self.historical_objects == 0
    }
}

/// Immutable, authenticated view of a published encrypted WAL. It never
/// creates a current writer or repairs an incomplete tail.
pub struct EncryptedWalReadOnly {
    database_dir: PathBuf,
    resources: EncryptedWalResources,
    manifest: EncryptedManifest,
    head: u64,
}

impl fmt::Debug for EncryptedWalReadOnly {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalReadOnly")
            .field("head", &self.head)
            .finish_non_exhaustive()
    }
}

impl EncryptedWalReadOnly {
    /// The caller owns a stable database snapshot and supplies its trusted
    /// identity and key policy independently of files in the target tree.
    pub fn open_existing_with_resources(
        database_dir: &Path,
        resources: EncryptedWalResources,
    ) -> Result<Self> {
        let history = resources.root.historical_refs()?;
        let root = resources.root.borrowed(&history);
        let verified = encrypted_recovery::visit_strict(
            database_dir,
            EncryptedRecoveryResources {
                config: &resources.config,
                governor: &resources.governor,
                memory: &resources.memory,
                provider: resources.provider.as_ref(),
                root,
            },
            |_| Ok(()),
        )?;
        let head = verified
            .summary
            .next_commit_seq
            .checked_sub(1)
            .ok_or_else(|| corrupt("encrypted WAL recovery sequence is invalid"))?;
        Ok(Self {
            database_dir: database_dir.to_owned(),
            resources,
            manifest: verified.manifest,
            head,
        })
    }

    pub fn head(&self) -> u64 {
        self.head
    }

    pub fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        self.manifest.retention_anchor.as_ref()
    }

    /// Compatibility spelling for [`Self::retention_anchor_epoch`].
    pub fn retention_anchor_generation(&self) -> Option<u64> {
        self.retention_anchor_epoch()
    }

    /// Monotonic epoch bound into the authenticated recovery pack selected by
    /// the current retention anchor. The on-disk v4 field keeps its legacy
    /// `retention_generation` name for format compatibility.
    pub fn retention_anchor_epoch(&self) -> Option<u64> {
        self.manifest.retention_generation
    }

    /// Returns low-cardinality key dependency counts from the authenticated
    /// immutable manifest without creating or repairing a WAL writer.
    pub fn key_dependency_snapshot(&self) -> Result<EncryptedWalKeyDependencySnapshot> {
        key_dependency_snapshot(&self.manifest, self.resources.root.key_id.as_str())
    }

    pub fn unresolved_commits(&self) -> &[crate::EncryptedWalUnresolvedCommitRange] {
        &self.manifest.unresolved_commits
    }

    pub fn settlement_checkpoint(&self) -> Result<Option<EncryptedWalSettlementProof>> {
        Ok(settlement_checkpoint(&self.manifest))
    }

    /// Recheck every selected physical byte before exposing callback results.
    /// A failing scan invalidates all state the caller staged in its callback.
    pub fn visit_authenticated_records(
        &self,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        visit_strict_selected(
            &self.database_dir,
            &self.resources,
            &self.manifest,
            self.head,
            visitor,
        )
    }

    /// Reauthenticate and deliver one exact post-retention range while this
    /// runtime remains immutably borrowed by its database transaction owner.
    /// Only intersecting sealed segments and, when needed, the bounded live
    /// current+witness are opened. Callback state is provisional until the
    /// complete method succeeds.
    pub fn visit_authenticated_range(
        &self,
        range: WalCommitRange,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedWalRangeInspection> {
        self.visit_authenticated_range_until(range, Deadline::unbounded(), visitor)
    }

    /// Deadline-aware sibling of [`Self::visit_authenticated_range`].
    pub fn visit_authenticated_range_until(
        &self,
        range: WalCommitRange,
        deadline: Deadline,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedWalRangeInspection> {
        visit_range_selected(
            FrozenRangeRead {
                database_dir: &self.database_dir,
                resources: &self.resources,
                governor: &self.resources.governor,
                manifest: &self.manifest,
                head: self.head,
                deadline,
            },
            range,
            visitor,
        )
    }
}

/// A checked physical inventory that keeps its WAL owner exclusively borrowed
/// until the backup has copied and verified every listed source.
#[derive(Debug)]
pub struct EncryptedWalBackupView<'a> {
    _owner: &'a mut EncryptedWalRuntime,
    head: u64,
    files: Vec<PathBuf>,
}

impl EncryptedWalBackupView<'_> {
    pub fn head(&self) -> u64 {
        self.head
    }

    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }
}

impl fmt::Debug for EncryptedWalRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalRuntime")
            .field("head", &self.head)
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

impl EncryptedWalRuntime {
    /// Fully authenticate the published WAL without publishing or repairing
    /// files. The caller holds the exclusive database root lock. This checks
    /// physical recovery only; Engine must still decode semantic records.
    pub fn inspect_existing_with_resources(
        database_dir: &Path,
        resources: &EncryptedWalResources,
    ) -> Result<u64> {
        let history = resources.root.historical_refs()?;
        let root = resources.root.borrowed(&history);
        let verified = encrypted_recovery::visit_writable(
            database_dir,
            EncryptedRecoveryResources {
                config: &resources.config,
                governor: &resources.governor,
                memory: &resources.memory,
                provider: resources.provider.as_ref(),
                root,
            },
            |_| Ok(()),
        )?;
        verified
            .summary
            .next_commit_seq
            .checked_sub(1)
            .ok_or_else(|| corrupt("encrypted WAL recovery sequence is invalid"))
    }

    /// The caller holds an exclusive database root lock for this owner's
    /// lifetime and has proved that no previous WAL publication exists.
    pub fn initialize_empty_with_resources(
        database_dir: &Path,
        resources: EncryptedWalResources,
    ) -> Result<Self> {
        Self::initialize_empty(database_dir, resources, Hooks::default())
    }

    /// The visitor may only mutate state that its caller discards if this
    /// entire authenticated restart fails.
    pub fn open_existing_with_resources(
        database_dir: &Path,
        resources: EncryptedWalResources,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<(Self, EncryptedWalRecoveryCoverage)> {
        let (runtime, coverage) =
            Self::open_existing(database_dir, resources, Hooks::default(), visitor)?;
        Ok((runtime, coverage.into()))
    }

    pub(crate) fn initialize_empty(
        database_dir: &Path,
        resources: EncryptedWalResources,
        hooks: Hooks,
    ) -> Result<Self> {
        let owner_nonce = new_owner_nonce()?;
        let history = resources.root.historical_refs()?;
        let root = resources.root.borrowed(&history);
        root.validate_disk(database_dir, &resources.governor)?;
        let directory = database_dir.join("wal");
        ensure_initial_directory(database_dir, &directory, &resources.governor)?;
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &resources.config,
            &resources.governor,
            &resources.memory,
            resources.provider.as_ref(),
            root,
        )?;
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &resources.config,
            &resources.governor,
            &resources.memory,
            resources.provider.as_ref(),
            root,
        )?;
        let mut current = segments.create_current(
            SegmentSeed {
                id: 1,
                generation: 1,
                first_commit_seq: 1,
            },
            &hooks,
        )?;
        let manifest = EncryptedManifest {
            format_version: 4,
            generation: 1,
            database_id: root.database_id,
            security_domain: root.security_domain,
            sealed: Vec::new(),
            unresolved_commits: Vec::new(),
            settlement: None,
            current: current.identity().clone(),
            durable_head: 0,
            retention_anchor: None,
            retention_generation: None,
        };
        current.activate(&manifests.publish(&manifest, &hooks)?)?;
        Ok(Self {
            database_dir: database_dir.to_owned(),
            resources,
            manifest,
            current: Some(current),
            head: 0,
            hooks,
            failed: false,
            owner_nonce,
            reserved_retention_epoch: 1,
            history_pins: None,
        })
    }

    pub(crate) fn open_existing(
        database_dir: &Path,
        resources: EncryptedWalResources,
        hooks: Hooks,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<(Self, RestartCoverage)> {
        let owner_nonce = new_owner_nonce()?;
        let history = resources.root.historical_refs()?;
        let root = resources.root.borrowed(&history);
        let restarted = encrypted_recovery::restart_writable(
            database_dir,
            EncryptedRecoveryResources {
                config: &resources.config,
                governor: &resources.governor,
                memory: &resources.memory,
                provider: resources.provider.as_ref(),
                root,
            },
            &hooks,
            visitor,
        )?;
        let coverage = restarted.coverage;
        let reserved_retention_epoch = restarted
            .manifest
            .generation
            .max(restarted.manifest.retention_generation.unwrap_or(0));
        Ok((
            Self {
                database_dir: database_dir.to_owned(),
                resources,
                manifest: restarted.manifest,
                current: Some(restarted.current),
                head: coverage.recovered_head,
                hooks,
                failed: false,
                owner_nonce,
                reserved_retention_epoch,
                history_pins: None,
            },
            coverage,
        ))
    }

    pub fn head(&self) -> u64 {
        self.head
    }

    /// Configured hard limit used by the authenticated recovery owner.
    /// Online adapters use this exact value to reject records that could not
    /// be decoded after restart instead of copying Engine-side configuration.
    #[must_use]
    pub fn recovery_memory_hard_bytes(&self) -> usize {
        self.resources.config.recovery_memory_hard_bytes
    }

    /// Low-cardinality writable-owner health used by an Engine coordinator
    /// after a maintenance publication error. No physical identity is
    /// exposed, and callers still must authenticate a reopen before recovery.
    pub fn is_fenced(&self) -> bool {
        self.failed
            || self.current.is_none()
            || self
                .current
                .as_ref()
                .is_some_and(|writer| writer.recovery_status().recovery_required)
    }

    /// Qualification-only controller for deterministic physical fault tests.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn fault_controller(&self) -> crate::FaultController {
        self.hooks.controller.clone()
    }

    /// Returns only low-cardinality key dependency counts from the already
    /// authenticated in-memory manifest. Writable open always republishes the
    /// selected manifest head and current segment with the active key.
    pub fn key_dependency_snapshot(&self) -> Result<EncryptedWalKeyDependencySnapshot> {
        self.require_active()?;
        let mut snapshot =
            key_dependency_snapshot(&self.manifest, self.resources.root.key_id.as_str())?;
        if let Some(pins) = &self.history_pins {
            // Within this live owner's fixed key epoch, historical sets are
            // nested suffixes: new identities always use its active key and
            // retention only removes a prefix. Their union is the largest.
            snapshot.historical_objects =
                snapshot.historical_objects.max(pins.historical_objects()?);
        }
        Ok(snapshot)
    }

    /// Capture the original current/witness committed prefixes without KMS,
    /// namespace reads or borrowing this runtime for the later authentication.
    /// The caller must retain its original exclusive database root lock for
    /// the complete capability lifetime, and keep this runtime and its active
    /// key policy alive. Do not reopen with another key while a prefix exists.
    /// Historical/Control objects require
    /// separate version owners before this can form a complete online backup.
    pub fn capture_current_prefix(&self) -> Result<crate::EncryptedWalCurrentPrefix> {
        self.require_active()?;
        self.current
            .as_ref()
            .expect("checked active")
            .capture_prefix(&self.resources, self.head)
    }

    pub fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        self.manifest.retention_anchor.as_ref()
    }

    /// Compatibility spelling for [`Self::retention_anchor_epoch`].
    pub fn retention_anchor_generation(&self) -> Option<u64> {
        self.retention_anchor_epoch()
    }

    /// Monotonic epoch bound into the authenticated recovery pack selected by
    /// the current retention anchor. It is independent from later ordinary
    /// WAL manifest generations.
    pub fn retention_anchor_epoch(&self) -> Option<u64> {
        self.manifest.retention_generation
    }

    /// Compatibility spelling for [`Self::next_retention_epoch`].
    pub fn next_retention_generation(&self) -> Result<u64> {
        self.next_retention_epoch()
    }

    /// Return the epoch for the immediate legacy retention publication. The
    /// future prefix-plan API owns durable in-process reservation separately.
    pub fn next_retention_epoch(&self) -> Result<u64> {
        self.require_active()?;
        self.manifest
            .generation
            .max(self.manifest.retention_generation.unwrap_or(0))
            .max(self.reserved_retention_epoch)
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL retention epoch exhausted"))
    }

    /// Authenticated, durable ranges whose client acknowledgement is unknown.
    /// Engine must settle each range before treating its records as confirmed.
    pub fn unresolved_commits(&self) -> &[crate::EncryptedWalUnresolvedCommitRange] {
        &self.manifest.unresolved_commits
    }

    /// Read the authenticated checkpoint for Engine's semantic recomputation.
    pub fn settlement_checkpoint(&self) -> Result<Option<EncryptedWalSettlementProof>> {
        self.require_active()?;
        Ok(settlement_checkpoint(&self.manifest))
    }

    /// Engine has proven the private State/Storage receipts for every current
    /// unresolved range under the exclusive root lock. Rotation publishes the
    /// proof in a new authenticated manifest and current object/DEK. A capacity
    /// denial before writer handoff permits retry. A publication failure requires reopen.
    pub fn publish_settlement(&mut self, proof: EncryptedWalSettlementProof) -> Result<()> {
        self.require_active()?;
        let ranges = &self.manifest.unresolved_commits;
        if ranges.is_empty()
            || usize::try_from(proof.covered_range_count).ok() != Some(ranges.len())
            || proof.covered_head != self.head
            || self
                .manifest
                .settlement
                .as_ref()
                .is_some_and(|previous| proof.covered_range_count <= previous.covered_range_count)
        {
            return Err(corrupt(
                "encrypted WAL settlement proof does not cover current head",
            ));
        }
        let mut expected_records = 0_u64;
        for range in ranges {
            let length = range
                .last_commit_seq
                .checked_sub(range.first_commit_seq)
                .and_then(|delta| delta.checked_add(1))
                .ok_or_else(|| corrupt("encrypted WAL settlement range is invalid"))?;
            expected_records = expected_records
                .checked_add(length)
                .ok_or_else(|| limit("encrypted WAL settlement record count exhausted"))?;
        }
        if proof.record_count != expected_records {
            return Err(corrupt("encrypted WAL settlement record count differs"));
        }
        let checkpoint = SettlementCheckpoint {
            covered_range_count: proof.covered_range_count,
            covered_head: proof.covered_head,
            record_count: proof.record_count,
            replay_digest: Digest32::blake3(proof.replay_digest),
            predecessor: self
                .manifest
                .settlement
                .as_ref()
                .map(SettlementCheckpoint::identity_digest),
        };
        self.rotate_transition(ReplacementTransition::Settlement(checkpoint))
    }

    /// Replace the fully authenticated WAL prefix with a durable recovery
    /// artifact already verified by the caller under the exclusive root lock.
    /// This does not delete retired files or validate the artifact itself.
    /// Capacity denial before handoff leaves the writer available for retry.
    /// A physical publication error fences this writer and requires reopen.
    pub fn advance_retention(&mut self, anchor: WalRetentionAnchor) -> Result<()> {
        self.require_active()?;
        let epoch = self.next_retention_epoch()?;
        crate::manifest::validate_anchor_fields(&anchor)?;
        if self.manifest.retention_anchor.as_ref() == Some(&anchor)
            && anchor.commit_seq == self.head
        {
            return Ok(());
        }
        if anchor.commit_seq != self.head
            || self
                .manifest
                .retention_anchor
                .as_ref()
                .is_some_and(|previous| anchor.commit_seq <= previous.commit_seq)
        {
            return Err(corrupt(
                "encrypted WAL retention must advance to current head",
            ));
        }
        require_settled_retention(&self.manifest)?;
        self.rotate_transition(ReplacementTransition::Retention { anchor, epoch })
    }

    /// Strictly reauthenticate and stream records after writable restart.
    /// Callback state is provisional: the caller must discard it if this
    /// method fails, including a late segment digest or head mismatch.
    pub fn visit_authenticated_records(
        &self,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        self.require_active()?;
        visit_strict_selected(
            &self.database_dir,
            &self.resources,
            &self.manifest,
            self.head,
            visitor,
        )
    }

    /// Reauthenticate and deliver one exact post-retention range while the
    /// database transaction owner keeps this writer immutably borrowed.
    pub fn visit_authenticated_range(
        &self,
        range: WalCommitRange,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedWalRangeInspection> {
        self.visit_authenticated_range_until(range, Deadline::unbounded(), visitor)
    }

    /// Deadline-aware sibling of [`Self::visit_authenticated_range`].
    pub fn visit_authenticated_range_until(
        &self,
        range: WalCommitRange,
        deadline: Deadline,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedWalRangeInspection> {
        self.require_active()?;
        visit_range_selected(
            FrozenRangeRead {
                database_dir: &self.database_dir,
                resources: &self.resources,
                governor: &self.resources.governor,
                manifest: &self.manifest,
                head: self.head,
                deadline,
            },
            range,
            visitor,
        )
    }

    /// Deadline-aware range read charged to an existing caller-owned I/O
    /// account. The account must be observed and share this WAL's exact device
    /// scheduling domain; this method never creates or renews an account.
    pub fn visit_authenticated_range_with_io_until(
        &self,
        range: WalCommitRange,
        operation_io: &DeviceIoGovernor,
        deadline: Deadline,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedWalRangeInspection> {
        self.require_active()?;
        if !self.resources.governor.shares_domain(operation_io) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "encrypted WAL range I/O account belongs to another device domain",
            ));
        }
        let deadline = operation_io.operation_deadline(deadline)?;
        let operation_io = operation_io.capture_required_operation()?;
        visit_range_selected(
            FrozenRangeRead {
                database_dir: &self.database_dir,
                resources: &self.resources,
                governor: &operation_io,
                manifest: &self.manifest,
                head: self.head,
                deadline,
            },
            range,
            visitor,
        )
    }

    /// The caller retains the exclusive database root lock. The returned
    /// borrow excludes this owner's writes, rotations and reclamation while
    /// its selected physical sources are copied and validated.
    pub fn backup_view(&mut self) -> Result<EncryptedWalBackupView<'_>> {
        self.require_active()?;
        visit_selected_with_backup_policy(
            &self.database_dir,
            &self.resources,
            &self.manifest,
            self.head,
            |_| Ok(()),
            true,
        )?;
        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        let directory = self.database_dir.join("wal");
        let (manifests, on_disk) = EncryptedManifestFiles::reopen(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
        )?;
        if on_disk != self.manifest {
            return Err(corrupt("encrypted WAL backup view differs from disk"));
        }
        let count = on_disk
            .sealed
            .len()
            .checked_add(1)
            .and_then(|segments| segments.checked_mul(2))
            .and_then(|files| files.checked_add(2))
            .ok_or_else(|| limit("encrypted WAL backup inventory size exhausted"))?;
        if count > self.resources.config.max_directory_entries {
            return Err(limit(
                "encrypted WAL backup inventory exceeds directory budget",
            ));
        }
        let mut files = Vec::new();
        files.try_reserve_exact(count).map_err(|_| {
            StableError::new(
                "MEMORY_ALLOCATION_FAILED",
                "encrypted WAL backup inventory allocation failed",
            )
        })?;
        files.push(directory.join("MANIFEST.head"));
        files.push(manifests.selected_slot_path()?);
        for segment in &on_disk.sealed {
            files.push(crate::files::encrypted_segment_path(
                &directory,
                segment.identity.id,
            ));
            files.push(crate::files::encrypted_witness_path(
                &directory,
                segment.identity.id,
            ));
        }
        files.push(crate::files::encrypted_segment_path(
            &directory,
            on_disk.current.id,
        ));
        files.push(crate::files::encrypted_witness_path(
            &directory,
            on_disk.current.id,
        ));
        let counters = WalNamespaceCounters::default();
        for source in &files {
            drop(namespace::verified_open(
                source,
                false,
                &self.resources.governor,
                IoContext::maintenance(),
                &counters,
            )?);
        }
        let head = self.head;
        Ok(EncryptedWalBackupView {
            _owner: self,
            head,
            files,
        })
    }

    /// The caller holds the original exclusive root lock and live key policy.
    /// Reauthenticate every live byte, then preserve active history intervals
    /// while removing eligible unreferenced namespace objects.
    pub fn reconcile_unreferenced_segments(&self) -> Result<crate::EncryptedReclaimReport> {
        if let Some(pins) = &self.history_pins {
            pins.check()?;
        }
        self.visit_authenticated_records(|_| Ok(()))?;
        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        root.validate_disk(&self.database_dir, &self.resources.governor)?;
        let directory = self.database_dir.join("wal");
        let (manifests, on_disk) = EncryptedManifestFiles::reopen(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
        )?;
        if on_disk != self.manifest {
            return Err(corrupt("encrypted WAL reclaim runtime differs from disk"));
        }
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
        )?;
        segments.reconcile_unreferenced_pinned(&self.manifest, &manifests, &self.hooks, |id| {
            self.history_pins
                .as_ref()
                .is_some_and(|pins| pins.contains(id))
        })
    }

    #[cfg(test)]
    pub(crate) fn rotate(&mut self) -> Result<()> {
        self.rotate_transition(ReplacementTransition::Rotate)
    }

    fn rotate_transition(&mut self, transition: ReplacementTransition) -> Result<()> {
        self.rotate_with_admission(transition, |_| Ok(()))
    }

    fn rotate_with_admission<T>(
        &mut self,
        transition: ReplacementTransition,
        admit: impl FnOnce(&CurrentSegmentWriter) -> Result<T>,
    ) -> Result<T> {
        self.require_active()?;
        let result = self.rotate_inner(transition, admit);
        if let Err(error) = &result
            && (self.current.is_none() || error.code != "DEVICE_CAPACITY")
        {
            self.failed = true;
            self.current = None;
        }
        result
    }

    fn rotate_inner<T>(
        &mut self,
        transition: ReplacementTransition,
        admit: impl FnOnce(&CurrentSegmentWriter) -> Result<T>,
    ) -> Result<T> {
        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        root.validate_disk(&self.database_dir, &self.resources.governor)?;
        let directory = self.database_dir.join("wal");
        let (mut manifests, on_disk) = EncryptedManifestFiles::reopen(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
        )?;
        if on_disk != self.manifest {
            return Err(corrupt("encrypted WAL runtime manifest differs from disk"));
        }
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
        )?;
        let capacity = segments.reserve_replacement_capacity(&manifests)?;
        let admitted = admit(self.current.as_ref().ok_or_else(runtime_failed)?)?;
        let current = self.current.take().ok_or_else(runtime_failed)?;
        let (replacement, manifest) = segments.rotate_current_reserved(
            current,
            &self.manifest,
            &mut manifests,
            transition,
            capacity,
            &self.hooks,
        )?;
        if manifest.durable_head != self.head {
            return Err(corrupt("encrypted WAL rotation head differs"));
        }
        self.manifest = manifest;
        self.current = Some(replacement);
        Ok(admitted)
    }

    fn require_active(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(runtime_failed());
        }
        Ok(())
    }
}

fn key_dependency_snapshot(
    manifest: &EncryptedManifest,
    active_key: &str,
) -> Result<EncryptedWalKeyDependencySnapshot> {
    let historical_identities = manifest
        .sealed
        .iter()
        .map(|segment| &segment.identity)
        .chain(std::iter::once(&manifest.current))
        .filter(|identity| identity.key_id != active_key)
        .count();
    let historical_objects = u64::try_from(historical_identities)
        .ok()
        .and_then(|count| count.checked_mul(2))
        .ok_or_else(|| limit("encrypted WAL dependency count overflows"))?;
    Ok(EncryptedWalKeyDependencySnapshot { historical_objects })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedWalRecoveryCoverage {
    pub witnessed_head: u64,
    pub recovered_head: u64,
    pub discarded_partial_bytes: u64,
}

/// Low-cardinality proof of one exact authenticated encrypted-WAL range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedWalRangeInspection {
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub selected_segments: usize,
    pub scanned_records: u64,
}

fn settlement_checkpoint(manifest: &EncryptedManifest) -> Option<EncryptedWalSettlementProof> {
    manifest
        .settlement
        .as_ref()
        .map(|checkpoint| EncryptedWalSettlementProof {
            covered_range_count: checkpoint.covered_range_count,
            covered_head: checkpoint.covered_head,
            record_count: checkpoint.record_count,
            replay_digest: checkpoint.replay_digest.blake3_bytes(),
        })
}

fn visit_strict_selected(
    database_dir: &Path,
    resources: &EncryptedWalResources,
    manifest: &EncryptedManifest,
    head: u64,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<u64> {
    visit_selected_with_backup_policy(database_dir, resources, manifest, head, visitor, false)
}

fn visit_selected_with_backup_policy(
    database_dir: &Path,
    resources: &EncryptedWalResources,
    manifest: &EncryptedManifest,
    head: u64,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    backup: bool,
) -> Result<u64> {
    let history = resources.root.historical_refs()?;
    let root = resources.root.borrowed(&history);
    let read = EncryptedRecoveryResources {
        config: &resources.config,
        governor: &resources.governor,
        memory: &resources.memory,
        provider: resources.provider.as_ref(),
        root,
    };
    let verified = if backup {
        encrypted_recovery::visit_backup_strict(database_dir, read, visitor)?
    } else {
        encrypted_recovery::visit_strict(database_dir, read, visitor)?
    };
    if verified.manifest != *manifest
        || verified.summary.next_commit_seq.checked_sub(1) != Some(head)
    {
        return Err(corrupt("encrypted WAL changed during verified replay"));
    }
    Ok(head)
}

struct FrozenRangeRead<'a> {
    database_dir: &'a Path,
    resources: &'a EncryptedWalResources,
    governor: &'a DeviceIoGovernor,
    manifest: &'a EncryptedManifest,
    head: u64,
    deadline: Deadline,
}

fn visit_range_selected(
    read: FrozenRangeRead<'_>,
    range: WalCommitRange,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<EncryptedWalRangeInspection> {
    let FrozenRangeRead {
        database_dir,
        resources,
        governor,
        manifest,
        head,
        deadline,
    } = read;
    deadline.check()?;
    let history = resources.root.historical_refs()?;
    let root = resources.root.borrowed(&history);
    let inspected = encrypted_recovery::visit_range_strict(
        database_dir,
        EncryptedRecoveryResources {
            config: &resources.config,
            governor,
            memory: &resources.memory,
            provider: resources.provider.as_ref(),
            root,
        },
        manifest,
        head,
        range,
        deadline,
        visitor,
    )?;
    Ok(EncryptedWalRangeInspection {
        first_commit_seq: inspected.first_commit_seq,
        last_commit_seq: inspected.last_commit_seq,
        record_count: inspected.record_count,
        selected_segments: inspected.selected_segments,
        scanned_records: inspected.scanned_records,
    })
}

impl From<RestartCoverage> for EncryptedWalRecoveryCoverage {
    fn from(value: RestartCoverage) -> Self {
        Self {
            witnessed_head: value.witnessed_head,
            recovered_head: value.recovered_head,
            discarded_partial_bytes: value.discarded_partial_bytes,
        }
    }
}

fn ensure_initial_directory(
    database_dir: &Path,
    directory: &Path,
    governor: &DeviceIoGovernor,
) -> Result<()> {
    let context = IoContext::commit_recovery();
    let counters = WalNamespaceCounters::default();
    let present =
        metadata_result_operation(governor, context, || {
            match std::fs::symlink_metadata(directory) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(crate::model::io_error(error)),
            }
        })?;
    if let Some(metadata) = present {
        if !metadata.file_type().is_dir() {
            return Err(corrupt("encrypted WAL directory is not real"));
        }
    } else {
        namespace::create_directory(directory, governor, context, &counters)?;
        namespace::sync_directory(database_dir, governor, context, &counters)?;
    }
    Ok(())
}

fn runtime_failed() -> StableError {
    StableError::new("RECOVERY_REQUIRED", "encrypted WAL runtime requires reopen")
}
