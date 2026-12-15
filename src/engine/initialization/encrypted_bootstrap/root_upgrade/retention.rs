//! Consume actual durable root authority before Storage preparation, then keep
//! the same record binding and original fees through the existing WAL task.
use super::*;
use crate::engine::initialization::encrypted_bootstrap::wal_owner::WalIoTask;
use crate::model::DurableRecord;
use cognivium_common::stream_io::DigestWriter;
use cognivium_wal::AuthenticatedEncryptedWalFreeze;

pub(in crate::engine) struct RetentionRootCommit {
    root: DurableRootFence,
    transaction: SharedMemoryBudget,
    binding: [u8; 32],
    bytes: usize,
    deadline: Deadline,
    // Fixed types/scratch are charged to the original catalog, not a new pool.
    _memory: MemoryReservation,
}

pub(in crate::engine) struct ReservedRetentionWal {
    task: WalIoTask,
    original: RetentionRootCommit,
}

pub(in crate::engine) struct DurableRetentionWal {
    task: WalIoTask,
    original: RetentionRootCommit,
}

impl RetentionRootCommit {
    pub(in crate::engine) fn original_deadline(&self) -> Deadline {
        self.deadline
    }

    /// Runtime invokes this off Engine after capturing its actual account, and
    /// calls require_initial under the original Engine guard before returning.
    pub(in crate::engine::initialization::encrypted_bootstrap) fn admit(
        root: DurableRootFence,
        transaction: SharedMemoryBudget,
        record: &DurableRecord,
        requested: Deadline,
    ) -> Result<Self> {
        let deadline = root.capture.deadline.min(requested);
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        require_some(record)?;
        if root.capture.head.checked_add(1) != Some(record.commit_seq()) {
            return Err(stale());
        }
        let memory = root
            .capture
            .parent
            .reserve(fee_bytes())
            .map_err(map_error)?;
        let bytes = crate::wal::validate_record_size(record)?;
        let mut digest = DigestWriter::default();
        serde_json::to_writer(&mut digest, record)?;
        let (binding, encoded) = digest.finish();
        if u64::try_from(bytes).ok() != Some(encoded) {
            return Err(payload_changed());
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(Self {
            root,
            transaction,
            binding,
            bytes,
            deadline,
            _memory: memory,
        })
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_initial(
        &self,
        source: &EncryptedReplayedBootstrap,
        transaction: &SharedMemoryBudget,
    ) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.require_owners(source, transaction)?;
        self.root.require_current(source)
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_payload(
        &self,
        payload: &[u8],
    ) -> Result<()> {
        if payload.len() != self.bytes || blake3::hash(payload).as_bytes() != &self.binding {
            return Err(payload_changed());
        }
        Ok(())
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn reserve(
        &self,
        source: &EncryptedReplayedBootstrap,
        transaction: &SharedMemoryBudget,
    ) -> Result<WalIoTask> {
        self.require_continuation(source, transaction)?;
        source.wal.reserve(self.root.capture.head, transaction)
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn require_continuation(
        &self,
        source: &EncryptedReplayedBootstrap,
        transaction: &SharedMemoryBudget,
    ) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.require_owners(source, transaction)?;
        let original = &self.root.capture;
        original
            .governor
            .for_source_operation(&source.backup_governor)
            .map_err(map_error)?;
        original.lease.require_current(
            &source.wal,
            &source.backup_catalog_memory,
            original.head,
        )?;
        // Initial binding already required a wholly ready encrypted writer.
        // A real prepared Storage ticket may now own its gate; its identity and
        // admission remain the typed final consumer's responsibility.
        if !source.storage.is_write_healthy()
            || source.state.commit_seq != original.head
            || source.storage.head().map_err(storage_error)?.0 != original.head
        {
            return Err(stale());
        }
        Ok(())
    }

    pub(in crate::engine::initialization::encrypted_bootstrap) fn into_reserved(
        self,
        task: WalIoTask,
    ) -> Result<ReservedRetentionWal> {
        self.root.capture.lease.require_reserved_task(&task)?;
        Ok(ReservedRetentionWal {
            task,
            original: self,
        })
    }

    fn require_owners(
        &self,
        source: &EncryptedReplayedBootstrap,
        transaction: &SharedMemoryBudget,
    ) -> Result<()> {
        let original = &self.root.capture;
        if !self.transaction.shares_account(transaction)
            || !original
                .parent
                .shares_account(&source.backup_catalog_memory)
            || !Arc::ptr_eq(&original.storage, &source.storage)
            || original.database_id != source.backup_root.database_id
            || original.security_domain != source.backup_root.security_domain
        {
            return Err(stale());
        }
        Ok(())
    }
}

impl ReservedRetentionWal {
    /// The caller retains its already charged PreparedCommit payload. No
    /// alternate bytes or automatic provider path can replace that binding.
    pub(in crate::engine) fn persist(
        mut self,
        payload: &[u8],
        ready: Option<Box<AuthenticatedEncryptedWalFreeze>>,
    ) -> Result<DurableRetentionWal> {
        self.original.require_payload(payload)?;
        let governor = self.original.root.capture.governor.clone();
        let deadline = self.original.deadline;
        governor
            .run_with_inherited_deadline(Some(deadline), || {
                Ok(self.task.run(|wal| {
                    crate::engine::encrypted_index_commit::append_root_bound_payload(
                        wal, payload, ready, deadline,
                    )
                }))
            })
            .map_err(map_error)??;
        Ok(DurableRetentionWal {
            task: self.task,
            original: self.original,
        })
    }
}

impl DurableRetentionWal {
    /// This check deliberately has no old-head or deadline revalidation. The
    /// actual WalIoTask checks owner/registration/DURABLE before invoking apply.
    pub(in crate::engine::initialization::encrypted_bootstrap) fn complete<T>(
        &mut self,
        source: &mut EncryptedReplayedBootstrap,
        transaction: &SharedMemoryBudget,
        apply: impl FnOnce(
            &mut cognivium_wal::EncryptedWalRuntime,
            &LocalStorage,
            &mut State,
        ) -> Result<T>,
    ) -> Result<T> {
        self.original.require_owners(source, transaction)?;
        let EncryptedReplayedBootstrap {
            wal,
            storage,
            state,
            ..
        } = source;
        self.task
            .complete(wal, |physical| apply(physical, storage, state))
    }
}

pub(in crate::engine::initialization::encrypted_bootstrap) fn require_some(
    record: &DurableRecord,
) -> Result<()> {
    if !matches!(record, DurableRecord::Integration(record)
        if record.supported_format_pair()
        && record.operation.requires_encrypted_retention_record_format())
    {
        return Err(Error::IncompatibleFormat(
            "root-bound Retention WAL requires an actual Some format15 record".into(),
        ));
    }
    Ok(())
}

const fn fee_bytes() -> usize {
    size_of::<ReservedRetentionWal>()
        + size_of::<DurableRetentionWal>()
        + size_of::<DigestWriter>()
        + 1024
}

fn payload_changed() -> Error {
    Error::CodedConflict {
        code: "ENCRYPTED_RETENTION_ROOT_PAYLOAD".into(),
        message: "Retention WAL bytes differ from the original root-bound record".into(),
    }
}
