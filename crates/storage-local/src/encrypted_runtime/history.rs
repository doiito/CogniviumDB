//! Reconcile verified startup history without opening the encrypted write gate.
use std::sync::Arc;

use cognivium_common::{Deadline, Result, StableError, publication::PublicationPhase};
use cognivium_resource_governor::IoContext;
use cognivium_storage_api::{Checkpoint, HistoryMutation};
use cognivium_storage_delta::{DeltaMemTable, PhysicalMergeCursor};
use cognivium_types::CommitSeq;

use crate::history::{Reconciliation, merge_history};
use crate::publication_faults::FaultPoint;
use crate::{LocalStorage, corrupt};

impl LocalStorage {
    /// Fixed successor identity for authenticated startup scratch. The caller
    /// holds the database root lock; reconciliation rechecks this pending head.
    pub fn encrypted_history_target_generation(&self, expected_head: CommitSeq) -> Result<u64> {
        self.require_encrypted_writable_replay_pending()?;
        let _maintenance = self.lock_maintenance()?;
        self.require_encrypted_writable_replay_pending()?;
        let state = self.read_state()?;
        if state.head != expected_head {
            return Err(StableError::new(
                "HISTORY_HEAD_CHANGED",
                "history scratch requires the exact pending storage head",
            ));
        }
        state
            .file_view
            .manifest
            .generation
            .checked_add(1)
            .ok_or_else(|| crate::limit("history scratch generation exhausted"))
    }

    /// Reconcile a complete projection at the WAL-proven startup head. This
    /// owner must still be awaiting authenticated replay completion. Existing
    /// managed versions require exact reconstructed matches, including deletes.
    /// The caller validates semantic history and its source before publication.
    pub fn reconcile_encrypted_history_pending_with_deadline(
        &self,
        expected_head: CommitSeq,
        history: impl IntoIterator<Item = Result<HistoryMutation>>,
        key_prefix: &str,
        type_url: &str,
        deadline: Deadline,
    ) -> Result<Checkpoint> {
        deadline.check()?;
        self.device_io.run_with_write_deadline(Some(deadline), || {
            self.require_encrypted_writable_replay_pending()?;
            let scope = Reconciliation::new(key_prefix, type_url)?;
            let _maintenance = self.lock_maintenance()?;
            self.require_encrypted_writable_replay_pending()?;
            let _context = IoContext::maintenance().enter()?;
            let (previous, delta) = {
                let state = self.read_state()?;
                if state.head != expected_head {
                    return Err(StableError::new(
                        "HISTORY_HEAD_CHANGED",
                        "history reconciliation requires the exact current storage head",
                    ));
                }
                (state.file_view.clone(), state.delta.snapshot())
            };
            let readers = previous
                .bases
                .iter()
                .map(Arc::as_ref)
                .chain(previous.runs.iter().map(|run| run.reader()))
                .collect::<Vec<_>>();
            let mut runtime = self.lock_encrypted_runtime()?;
            if runtime.manifest.logical != previous.manifest {
                return Err(corrupt(
                    "encrypted Storage physical and logical views differ",
                ));
            }
            let (manifest, digest) = runtime.with_owner(self, |owner, physical| {
                let metadata = owner.admit_history_metadata(physical)?;
                let next_delta = DeltaMemTable::with_budget(
                    self.config.delta_limits(),
                    self.delta_budget.clone(),
                )?;
                let existing =
                    PhysicalMergeCursor::through_delta(&readers, delta.cursor(), expected_head)?;
                let merged = merge_history(
                    self,
                    existing,
                    history.into_iter(),
                    expected_head,
                    Some(deadline),
                    Some(scope),
                )?;
                deadline.check()?;
                // A later stage can leave a finalized create-new candidate. Fence
                // until authenticated reopen on every incomplete publication path.
                let mut publication = self
                    .publication_fence
                    .begin_io(PublicationPhase::DataWrite)?;
                let mut prepared =
                    owner.prepare_history(physical, expected_head, merged, deadline, metadata)?;
                self.publication_hooks
                    .hit(FaultPoint::EncryptedHistoryPrepared)?;
                // Paid retirement belongs to the original format owner. Keep
                // this parent check without a parallel uncharged State list.
                {
                    let state = self.state.write().map_err(|_| {
                        StableError::new("LOCK_POISONED", "storage write lock poisoned")
                    })?;
                    if state.head != expected_head || !Arc::ptr_eq(&state.file_view, &previous) {
                        return Err(corrupt(
                            "encrypted Storage state changed during history reconciliation",
                        ));
                    }
                }
                deadline.check()?;
                publication.at(PublicationPhase::PointerReplace);
                let (file_view, digest) = owner.publish_prepared_history(
                    physical,
                    &mut prepared,
                    deadline,
                    &self.publication_hooks,
                )?;
                self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
                let mut state = self.state.write().map_err(|_| {
                    StableError::new("LOCK_POISONED", "storage write lock poisoned")
                })?;
                if state.head != expected_head || !Arc::ptr_eq(&state.file_view, &previous) {
                    return Err(corrupt(
                        "encrypted Storage state changed before history install",
                    ));
                }
                let old_view = std::mem::replace(&mut state.file_view, file_view);
                let old_delta = std::mem::replace(&mut state.delta, next_delta);
                state.last_checkpoint_input_rows = prepared.rows;
                state.last_checkpoint_output_segments = state.file_view.bases.len();
                state.last_checkpoint_max_buffered_rows = prepared.maximum_buffered_rows;
                state.last_checkpoint_max_buffered_bytes = prepared.maximum_buffered_bytes;
                state.last_checkpoint_encoded_bytes = prepared.encoded_bytes;
                state.last_error_code = None;
                publication.at(PublicationPhase::MemoryInstall);
                self.publication_hooks.hit(FaultPoint::Installed)?;
                publication.complete();
                drop(state);
                drop((old_delta, old_view));
                Ok((prepared.manifest, digest))
            })?;
            runtime.invalidate_backup(manifest);
            Ok(Checkpoint {
                commit_seq: expected_head,
                manifest_digest: digest,
            })
        })
    }
}
