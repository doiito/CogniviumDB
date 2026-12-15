//! One Engine capture; original pack/WAL authentication proves captured Storage S.
mod inputs;

use super::artifact_backup::CapturedIndexArtifactBackup;
use super::wal_backup_sources::CapturedWalBackupSources;
use super::*;
use crate::engine::initialization::encrypted_replay::StoragePrefixProof;
use crate::engine::recovery_pack::encrypted_anchor::{history, owned::PackVersion};
use cognivium_recovery_pack_local::{
    EncryptedPackReadContext, EncryptedPackReadExpectation, RecoveryPackResources,
};
use cognivium_storage_local::EncryptedStorageBackupSnapshot;

pub(in crate::engine) struct CapturedRootBackupData {
    wal: CapturedWalBackupSources,
    storage: EncryptedStorageBackupSnapshot,
    pack: Option<Arc<PackVersion>>,
    context: Arc<Context>,
}

struct Context {
    directory: PathBuf,
    root: EncryptedBootstrapRoot,
    provider: Arc<dyn KeyProvider>,
    io: DeviceIoGovernor,
    parent: SharedMemoryBudget,
    _root: Arc<CapturedIndexArtifactBackup>,
    _memory: MemoryReservation,
}

impl EncryptedReplayedBootstrap {
    pub(in crate::engine) fn capture_root_backup_data(
        &mut self,
        root: Arc<CapturedIndexArtifactBackup>,
    ) -> Result<CapturedRootBackupData> {
        root.require_owner(self)?;
        let io = root.original_io()?;
        let mut bytes = add(
            size_of::<Context>() + size_of::<CapturedRootBackupData>() + 256,
            mul(add(self.database_dir.as_os_str().len(), 64)?, 4)?,
        )?;
        bytes = add(bytes, self.backup_root.active_key_id.len())?;
        bytes = add(
            bytes,
            mul(
                self.backup_root.historical_key_ids.len() + 1,
                size_of::<String>() + size_of::<&str>() + 64,
            )?,
        )?;
        for key in &self.backup_root.historical_key_ids {
            bytes = add(bytes, key.len())?;
        }
        let memory = self
            .backup_catalog_memory
            .reserve(bytes)
            .map_err(metadata_error)?;
        let wal = self.capture_wal_backup_sources(root.clone())?;
        let storage = self
            .storage
            .capture_encrypted_backup_snapshot()
            .map_err(storage_error)?;
        if wal.head() != self.state.commit_seq || storage.logical_head().0 != wal.head() {
            return Err(corrupt("captured Root WAL/Storage logical heads differ"));
        }
        // Reject foreign original accounts before any provider or namespace work.
        io.for_source_operation(storage.source_io())
            .map_err(metadata_error)?;
        let pack = {
            let wal = self.wal.access()?;
            self.pack_owners
                .current(wal.retention_anchor(), wal.retention_anchor_epoch())?
        };
        let context = Arc::new(Context {
            directory: self.database_dir.clone(),
            root: self.backup_root.clone(),
            provider: self.backup_provider.clone(),
            io,
            parent: self.backup_catalog_memory.clone(),
            _root: root,
            _memory: memory,
        });
        Ok(CapturedRootBackupData {
            wal,
            storage,
            pack,
            context,
        })
    }
}

impl CapturedRootBackupData {
    pub(in crate::engine) fn head(&self) -> u64 {
        self.wal.head()
    }

    pub(in crate::engine) fn durable_head(&self) -> u64 {
        self.storage.durable_head().0
    }

    pub(in crate::engine) fn authenticate_into_plan(
        self,
        config: &DatabaseConfig,
        replay: &EncryptedReplayResources<'_>,
        plan: &mut BackupPlan,
    ) -> Result<()> {
        let Self {
            wal,
            storage,
            pack,
            context,
        } = self;
        if config.data_dir != context.directory
            || !context.parent.shares_account(replay.catalog_memory)
        {
            return Err(corrupt(
                "captured Root path or original catalog account differs",
            ));
        }
        let head = wal.head();
        let deadline = context
            .io
            .operation_deadline(Deadline::unbounded())
            .map_err(metadata_error)?;
        let mut proof = StoragePrefixProof::new(
            storage.durable_head().0,
            head,
            &config.recovery,
            replay.page_codecs.clone(),
            replay.proof_memory.clone(),
        )?;
        let mut next = 1_u64;
        let mut visit = |seq, payload: &[u8]| {
            let record =
                super::super::encrypted_history::decode_record(seq, payload, &context.parent)?;
            proof.append(&record)
        };
        if let Some(owner) = &pack {
            let mut keys = Vec::with_capacity(context.root.historical_key_ids.len() + 1);
            keys.push(context.root.active_key_id.as_str());
            keys.extend(context.root.historical_key_ids.iter().map(String::as_str));
            let descriptor = owner.descriptor();
            let mut callback_error = None;
            let inspection = owner.source().visit_with_resources(
                descriptor,
                &config.recovery.pack,
                RecoveryPackResources::new(
                    &context.io,
                    IoContext::commit_recovery(),
                    &replay.page_codecs,
                )
                .with_deadline(deadline),
                EncryptedPackReadContext {
                    provider: context.provider.as_ref(),
                    expected: EncryptedPackReadExpectation {
                        database_id: context.root.database_id,
                        security_domain: context.root.security_domain,
                        generation: descriptor.generation,
                        allowed_key_ids: &keys,
                    },
                    memory: &context.parent,
                },
                |seq, payload| match history::observe(seq, payload, &mut next, &mut visit) {
                    Ok(()) => Ok(()),
                    Err(error) => {
                        callback_error = Some(error);
                        Err(visitor_aborted())
                    }
                },
            );
            if let Some(error) = callback_error {
                return Err(error);
            }
            let inspection = inspection.map_err(crate::engine::recovery_pack::provider_error)?;
            if inspection.descriptor != descriptor.logical {
                return Err(corrupt("captured pack logical descriptor differs"));
            }
        }
        let mut callback_error = None;
        let authenticated = wal.authenticate_with(|frame| {
            match history::observe(frame.commit_seq, &frame.payload, &mut next, &mut visit) {
                Ok(()) => Ok(()),
                Err(error) => {
                    callback_error = Some(error);
                    Err(visitor_aborted())
                }
            }
        });
        if let Some(error) = callback_error {
            return Err(error);
        }
        let wal = authenticated?;
        let original = wal.snapshot();
        match (
            &pack,
            original.retention_anchor(),
            original.retention_anchor_epoch(),
        ) {
            (None, None, None) => {}
            (Some(owner), Some(anchor), Some(epoch)) => {
                owner.require_binding(anchor, epoch)?;
                let d = &owner.descriptor().logical;
                if d.first_commit_seq != anchor.first_commit_seq
                    || d.last_commit_seq != anchor.last_commit_seq
                    || d.record_count != anchor.record_count
                    || d.last_commit_seq != anchor.commit_seq
                {
                    return Err(corrupt(
                        "captured pack coverage differs from authenticated WAL anchor",
                    ));
                }
            }
            _ => {
                return Err(corrupt(
                    "captured pack owner differs from authenticated WAL anchor",
                ));
            }
        }
        if original.head() != head || head.checked_add(1) != Some(next) {
            return Err(corrupt(
                "captured complete history does not reach original H",
            ));
        }
        let io = context
            .io
            .for_source_operation(storage.source_io())
            .map_err(metadata_error)?;
        let storage = io
            .run_with_inherited_deadline(None, || storage.authenticate())
            .map_err(storage_error)?;
        let verified = storage
            .with_durable_snapshot(Some(deadline), |snapshot| Ok(proof.finish(snapshot, head)))
            .map_err(storage_error)??;
        if verified != storage.durable_head().0 {
            return Err(corrupt("captured Storage S verification differs"));
        }
        // No source is exposed to publication until complete history and S verify.
        wal.add_to_plan(plan)?;
        if let Some(pack) = pack {
            inputs::add_pack(pack, context.clone(), plan)?;
        }
        inputs::add_storage(storage, context, io, plan)
    }
}

impl std::fmt::Debug for CapturedRootBackupData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapturedRootBackupData")
            .field("head", &self.head())
            .field("durable_head", &self.durable_head())
            .field("pack", &self.pack.is_some())
            .finish_non_exhaustive()
    }
}

fn corrupt(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
fn visitor_aborted() -> StableError {
    StableError::new(
        "ENCRYPTED_HISTORY_VISITOR",
        "captured history visitor aborted",
    )
}
fn metadata_error(error: StableError) -> Error {
    super::encrypted_index_artifact_error(error)
}
fn overflow() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_BACKUP_DATA_MEMORY".into(),
        message: "captured Root data metadata overflows".into(),
    }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
