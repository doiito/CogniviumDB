//! One Runtime-minted WAL commit point, independent of later Runtime borrows.
use super::*;
use crate::encrypted_segment_files::SealedBackupProof;
use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};

mod inventory;
pub use inventory::{EncryptedWalBackupFile, EncryptedWalBackupFileName};

/// Captured WAL inputs. Keep the original runtime, database root lock and
/// active-key policy alive for this capability's complete lifetime. The final
/// database snapshot must also own Storage/anchor/catalog/replication sources.
pub struct EncryptedWalBackupSnapshot {
    control: EncryptedWalControlVersion,
    current: crate::EncryptedWalCurrentPrefix,
    history: EncryptedWalHistoryLease,
    history_owner: Arc<history_lease::HistoryPins>,
    database_dir: PathBuf,
    _owner: MemoryReservation,
}

/// Fully authenticated WAL inputs and bounded physical inventory at one H.
/// All iterator inputs borrow this owner, keeping its history/key pins live
/// through copying and durable backup publication. Semantic visitor output is
/// provisional until authentication returns successfully.
pub struct AuthenticatedEncryptedWalBackupSnapshot {
    control: AuthenticatedEncryptedWalControlVersion,
    current: crate::AuthenticatedEncryptedWalCurrentPrefix,
    _history: EncryptedWalHistoryLease,
    sealed: Vec<SealedBackupProof>,
    _inventory_owner: MemoryReservation,
    _owner: MemoryReservation,
}

impl fmt::Debug for EncryptedWalBackupSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalBackupSnapshot")
            .field("head", &self.head())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for AuthenticatedEncryptedWalBackupSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticatedEncryptedWalBackupSnapshot")
            .field("head", &self.head())
            .field("sealed", &self.sealed.len())
            .finish_non_exhaustive()
    }
}

fn capture_charge(path_bytes: usize) -> Result<usize> {
    let envelope = size_of::<[usize; 8]>();
    // Child capabilities already charge their inline objects. Reserve only
    // wrapper metadata, plus retained/scratch directory and filename buffers.
    let raw = size_of::<EncryptedWalBackupSnapshot>()
        - size_of::<EncryptedWalControlVersion>()
        - size_of::<crate::EncryptedWalCurrentPrefix>()
        - size_of::<EncryptedWalHistoryLease>();
    let authenticated = size_of::<AuthenticatedEncryptedWalBackupSnapshot>()
        - size_of::<AuthenticatedEncryptedWalControlVersion>()
        - size_of::<crate::AuthenticatedEncryptedWalCurrentPrefix>()
        - size_of::<EncryptedWalHistoryLease>();
    path_bytes
        .checked_add(4 + 32 + envelope)
        .and_then(|n| n.checked_mul(4))
        .and_then(|n| n.checked_add(raw.max(authenticated)))
        .and_then(|n| n.checked_add(32 + envelope))
        .ok_or_else(|| limit("encrypted WAL backup capture memory overflow"))
}

impl EncryptedWalRuntime {
    /// Shares original Control/current/history at exactly one commit point;
    /// no KMS, namespace, payload clone, I/O admission or per-history-file FD.
    pub fn capture_backup_snapshot(&mut self) -> Result<EncryptedWalBackupSnapshot> {
        self.require_active()?;
        crate::deadline_io::WalIo::unbounded(&self.resources.governor, IoContext::bulk())
            .check()?;
        let owner = self
            .resources
            .memory
            .reserve_adapter_decode(capture_charge(self.database_dir.as_os_str().len())?)?;
        let database_dir = retention_plan::try_clone_path(&self.database_dir)?;
        let control = self.capture_control_version()?;
        let current = self.capture_current_prefix()?;
        let history = self.capture_history_lease()?;
        let history_owner = self
            .history_pins
            .as_ref()
            .expect("captured history registry")
            .clone();
        Ok(EncryptedWalBackupSnapshot {
            control,
            current,
            history,
            history_owner,
            database_dir,
            _owner: owner,
        })
    }
}

impl EncryptedWalBackupSnapshot {
    pub fn source_io(&self) -> &DeviceIoGovernor {
        &self.control.resources().governor
    }

    pub fn head(&self) -> u64 {
        self.current.head()
    }

    pub fn authenticate(
        self,
        mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<AuthenticatedEncryptedWalBackupSnapshot> {
        if self.history.head() != self.head()
            || !self.history.belongs_to(&self.history_owner)
            || !self.control.matches_prefix(&self.current)?
        {
            return Err(corrupt("encrypted WAL backup captured owners differ"));
        }
        let Self {
            control,
            current,
            history,
            history_owner: _,
            database_dir,
            _owner: owner,
        } = self;
        let control = control.authenticate()?;
        let resources = control.resources();
        let manifest = control.manifest();
        if !current.matches_manifest(manifest, &resources.memory) {
            return Err(corrupt("encrypted WAL backup selected current differs"));
        }
        let count = manifest
            .sealed
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(2))
            .ok_or_else(|| limit("encrypted WAL backup file count exhausted"))?;
        if count > resources.config.max_directory_entries {
            return Err(limit(
                "encrypted WAL backup inventory exceeds directory budget",
            ));
        }
        let capacity = manifest.sealed.len();
        let bytes = capacity
            .checked_mul(size_of::<SealedBackupProof>())
            .and_then(|n| n.checked_add(size_of::<[usize; 8]>()))
            .ok_or_else(|| limit("encrypted WAL backup inventory memory overflow"))?;
        let mut inventory_owner = resources.memory.reserve_adapter_decode(bytes)?;
        let mut sealed = Vec::new();
        sealed
            .try_reserve_exact(capacity)
            .map_err(|_| resources.memory.allocation_failed())?;
        let actual = sealed
            .capacity()
            .checked_mul(size_of::<SealedBackupProof>())
            .and_then(|n| n.checked_add(size_of::<[usize; 8]>()))
            .ok_or_else(|| limit("encrypted WAL backup inventory allocation overflow"))?;
        if actual > inventory_owner.bytes() {
            inventory_owner.grow(actual - inventory_owner.bytes())?;
        }
        let directory = database_dir.join("wal");
        let policy = resources.root.historical_refs()?;
        let decoder = EncryptedSegmentFiles::new(
            &directory,
            &resources.config,
            &resources.governor,
            &resources.memory,
            resources.provider.as_ref(),
            resources.root.borrowed(&policy),
        )?;
        let mut head =
            decoder.visit_backup_history(manifest, &mut visitor, |proof| sealed.push(proof))?;
        let current = current.authenticate(|frame| {
            if head.checked_add(1) != Some(frame.commit_seq) {
                return Err(corrupt("encrypted WAL backup replay sequence differs"));
            }
            head = frame.commit_seq;
            visitor(frame)
        })?;
        if head != current.head() {
            return Err(corrupt("encrypted WAL backup replay head differs"));
        }
        resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        drop(decoder);
        drop(policy);
        Ok(AuthenticatedEncryptedWalBackupSnapshot {
            control,
            current,
            _history: history,
            sealed,
            _inventory_owner: inventory_owner,
            _owner: owner,
        })
    }
}

impl AuthenticatedEncryptedWalBackupSnapshot {
    pub fn unresolved_commits(&self) -> &[crate::EncryptedWalUnresolvedCommitRange] {
        &self.control.manifest().unresolved_commits
    }
    pub fn settlement_checkpoint(&self) -> Result<Option<EncryptedWalSettlementProof>> {
        Ok(super::settlement_checkpoint(self.control.manifest()))
    }
    pub fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        self.control.manifest().retention_anchor.as_ref()
    }
    pub fn retention_anchor_epoch(&self) -> Option<u64> {
        self.control.manifest().retention_generation
    }
    pub fn head(&self) -> u64 {
        self.current.head()
    }
    pub fn retained_after(&self) -> u64 {
        self.control
            .manifest()
            .retention_anchor
            .as_ref()
            .map_or(0, |a| a.commit_seq)
    }
    pub fn generation(&self) -> u64 {
        self.control.generation()
    }
    /// This exact captured account governs subsequent physical copying.
    /// Raw pinned inputs do not independently debit the account.
    pub fn source_io(&self) -> &DeviceIoGovernor {
        self.control.source_io()
    }
    pub fn files(&self) -> impl ExactSizeIterator<Item = EncryptedWalBackupFile<'_>> {
        inventory::Files::new(self)
    }
}
