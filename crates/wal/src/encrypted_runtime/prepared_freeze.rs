//! Parent-bound ordinary rotation with all fresh keys prepared off-runtime.

use std::{fmt, path::PathBuf};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_resource_governor::IoContext;

use super::{EncryptedWalResources, EncryptedWalRuntime};
use crate::{
    deadline_io::WalIo,
    encrypted_manifest_files::{
        AuthenticatedManifestParent, EncryptedManifestFiles, PreparedManifestPublication,
    },
    encrypted_record::RecordPlan,
    encrypted_segment_files::{EncryptedSegmentFiles, PreparedCurrentSegment},
    model::{corrupt, limit},
};

use super::retention_plan::{
    manifest_model_fingerprint, shared_history_fingerprint, try_clone_path, try_clone_resources,
};

/// Exact live-parent authority captured without filesystem or KMS access.
/// Callers can only obtain it from its owning runtime.
pub struct EncryptedWalFreezeRequest {
    owner_nonce: [u8; 16],
    parent_generation: u64,
    parent_manifest_head: u64,
    runtime_head: u64,
    manifest_fingerprint: [u8; 32],
    history_fingerprint: [u8; 32],
    current_fingerprint: [u8; 32],
    current_file_lengths: (u64, u64),
    source: FreezeSource,
}

impl fmt::Debug for EncryptedWalFreezeRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalFreezeRequest")
            .field("stage", &"captured")
            .finish_non_exhaustive()
    }
}

/// Four single-use active-key sealers for one exact ordinary rotation.
pub struct PreparedEncryptedWalFreeze {
    request: EncryptedWalFreezeRequest,
    current: PreparedCurrentSegment,
    manifest: PreparedManifestPublication,
    deadline: Option<Deadline>,
}

/// Single-use final parent authentication. Publication performs no KMS calls.
pub struct AuthenticatedEncryptedWalFreeze {
    prepared: PreparedEncryptedWalFreeze,
    parent: AuthenticatedManifestParent,
    current: crate::encrypted_segment_files::AuthenticatedCurrent,
    deadline: Option<Deadline>,
}
impl fmt::Debug for AuthenticatedEncryptedWalFreeze {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticatedEncryptedWalFreeze")
            .finish_non_exhaustive()
    }
}

impl PreparedEncryptedWalFreeze {
    /// Authenticate without adding a caller deadline. An existing preparation
    /// endpoint is retained; otherwise the original per-I/O governor applies.
    pub fn authenticate_parent(self) -> Result<AuthenticatedEncryptedWalFreeze> {
        self.authenticate_parent_with_deadline(None)
    }

    /// Final KMS authentication outside the live runtime borrow. The original
    /// preparation deadline remains an upper bound for this one-use authority.
    pub fn authenticate_parent_until(
        self,
        deadline: Deadline,
    ) -> Result<AuthenticatedEncryptedWalFreeze> {
        self.authenticate_parent_with_deadline(Some(deadline))
    }

    fn authenticate_parent_with_deadline(
        self,
        deadline: Option<Deadline>,
    ) -> Result<AuthenticatedEncryptedWalFreeze> {
        let deadline = self.deadline.into_iter().chain(deadline).min();
        let source = &self.request.source;
        let history = source.resources.root.historical_refs()?;
        let root = source.resources.root.borrowed(&history);
        match deadline {
            Some(deadline) => root.validate_disk_until(
                &source.database_dir,
                &source.resources.governor,
                deadline,
            )?,
            None => root.validate_disk(&source.database_dir, &source.resources.governor)?,
        }
        let (owner, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
            &source.database_dir.join("wal"),
            &source.resources.config,
            &source.resources.governor,
            &source.resources.memory,
            source.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        if manifest_model_fingerprint(&on_disk)? != self.request.manifest_fingerprint {
            return Err(freeze_stale());
        }
        let parent = owner.into_authenticated_parent()?;
        let segments = EncryptedSegmentFiles::new_with_deadline(
            &source.database_dir.join("wal"),
            &source.resources.config,
            &source.resources.governor,
            &source.resources.memory,
            source.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        let current = segments
            .authenticate_current(&on_disk, self.request.current_file_lengths)?
            .ok_or_else(freeze_stale)?;
        if current.frozen_head() != self.request.runtime_head {
            return Err(freeze_stale());
        }
        WalIo::with_optional_deadline(
            &source.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        )
        .check()?;
        Ok(AuthenticatedEncryptedWalFreeze {
            prepared: self,
            parent,
            current,
            deadline,
        })
    }
}

impl fmt::Debug for PreparedEncryptedWalFreeze {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedWalFreeze")
            .field("stage", &"prepared")
            .finish_non_exhaustive()
    }
}

struct FreezeSource {
    database_dir: PathBuf,
    resources: EncryptedWalResources,
}

impl EncryptedWalFreezeRequest {
    /// Authenticate the captured parent, admit both physical publications and
    /// generate all four fresh sealers without borrowing the live runtime.
    pub fn prepare(self) -> Result<PreparedEncryptedWalFreeze> {
        self.prepare_with_deadline(None)
    }

    /// Deadline-aware sibling of [`Self::prepare`]. One absolute endpoint is
    /// preserved through root validation, namespace admission and all KMS
    /// generate calls.
    pub fn prepare_until(self, deadline: Deadline) -> Result<PreparedEncryptedWalFreeze> {
        self.prepare_with_deadline(Some(deadline))
    }

    fn prepare_with_deadline(
        self,
        deadline: Option<Deadline>,
    ) -> Result<PreparedEncryptedWalFreeze> {
        let (current, manifest) = {
            let io = WalIo::with_optional_deadline(
                &self.source.resources.governor,
                IoContext::commit_recovery(),
                deadline,
            );
            io.check()?;
            let history = self.source.resources.root.historical_refs()?;
            let root = self.source.resources.root.borrowed(&history);
            match deadline {
                Some(deadline) => root.validate_disk_until(
                    &self.source.database_dir,
                    &self.source.resources.governor,
                    deadline,
                )?,
                None => {
                    root.validate_disk(&self.source.database_dir, &self.source.resources.governor)?
                }
            }
            let directory = self.source.database_dir.join("wal");
            let (manifests, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
                &directory,
                &self.source.resources.config,
                &self.source.resources.governor,
                &self.source.resources.memory,
                self.source.resources.provider.as_ref(),
                root,
                deadline,
            )?;
            if on_disk.generation != self.parent_generation
                || on_disk.durable_head != self.parent_manifest_head
                || manifest_model_fingerprint(&on_disk)? != self.manifest_fingerprint
            {
                return Err(freeze_stale());
            }
            let segments = EncryptedSegmentFiles::new_with_deadline(
                &directory,
                &self.source.resources.config,
                &self.source.resources.governor,
                &self.source.resources.memory,
                self.source.resources.provider.as_ref(),
                root,
                deadline,
            )?;
            let generation = self
                .parent_generation
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))?;
            let first_commit_seq = self
                .runtime_head
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
            let current = segments.prepare_next_current(generation, first_commit_seq)?;
            let manifest = manifests.prepare_next_publication(&on_disk, current.object_id())?;
            io.check()?;
            (current, manifest)
        };
        Ok(PreparedEncryptedWalFreeze {
            request: self,
            current,
            manifest,
            deadline,
        })
    }
}

impl EncryptedWalRuntime {
    /// Capture an ordinary rotation only when the live current contains at
    /// least one record. `None` means the current head is already sealed.
    pub fn capture_prepared_freeze(&self) -> Result<Option<EncryptedWalFreezeRequest>> {
        self.require_active()?;
        let boundary = self
            .head
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        if self.manifest.current.first_commit_seq == boundary {
            return Ok(None);
        }
        if self.manifest.current.first_commit_seq > self.head {
            return Err(corrupt("encrypted WAL current boundary differs from head"));
        }
        let current_fingerprint = self
            .current
            .as_ref()
            .expect("checked active")
            .publication_fingerprint();
        Ok(Some(EncryptedWalFreezeRequest {
            owner_nonce: self.owner_nonce,
            parent_generation: self.manifest.generation,
            parent_manifest_head: self.manifest.durable_head,
            runtime_head: self.head,
            manifest_fingerprint: manifest_model_fingerprint(&self.manifest)?,
            history_fingerprint: shared_history_fingerprint(&self.manifest)?,
            current_fingerprint,
            current_file_lengths: self
                .current
                .as_ref()
                .expect("checked active")
                .publication_file_lengths(),
            source: FreezeSource {
                database_dir: try_clone_path(&self.database_dir)?,
                resources: try_clone_resources(&self.resources)?,
            },
        }))
    }

    /// Consume a prepared ordinary rotation after exact parent revalidation.
    /// Every stale path returns before taking the live current writer.
    pub fn publish_prepared_freeze(&mut self, prepared: PreparedEncryptedWalFreeze) -> Result<()> {
        self.publish_prepared_freeze_with_deadline(prepared, None, None, None, |_, _| Ok(()))
    }

    /// Deadline-aware sibling of [`Self::publish_prepared_freeze`]. Expiry
    /// before live-writer ownership transfer is retryable and leaves the
    /// runtime active; expiry after transfer follows the normal recovery fence.
    pub fn publish_prepared_freeze_until(
        &mut self,
        prepared: PreparedEncryptedWalFreeze,
        deadline: Deadline,
    ) -> Result<()> {
        self.publish_prepared_freeze_with_deadline(prepared, Some(deadline), None, None, |_, _| {
            Ok(())
        })
    }

    /// Final local CAS and byte-bound recheck; never calls an external provider.
    /// Keeps any original preparation/authentication deadline without adding one.
    pub fn publish_authenticated_freeze(
        &mut self,
        ready: AuthenticatedEncryptedWalFreeze,
    ) -> Result<()> {
        self.publish_authenticated_with_admission(ready, None, |_, _| Ok(()))
    }

    /// Deadline-aware local publication, retaining the earliest endpoint from
    /// preparation, authentication and this caller.
    pub fn publish_authenticated_freeze_until(
        &mut self,
        ready: AuthenticatedEncryptedWalFreeze,
        deadline: Deadline,
    ) -> Result<()> {
        self.publish_authenticated_with_admission(ready, Some(deadline), |_, _| Ok(()))
    }

    /// Publish the authenticated replacement with the original record already admitted.
    /// The returned append holds the capacity permit, an exclusive borrow of this writer,
    /// and a reference to the original payload.
    pub fn rotate_for_authenticated_append<'a>(
        &'a mut self,
        ready: AuthenticatedEncryptedWalFreeze,
        payload: &'a [u8],
        deadline: Option<Deadline>,
    ) -> Result<super::RotatedEncryptedWalAppend<'a>> {
        let (capacity, deadline) =
            self.publish_authenticated_with_admission(ready, deadline, |writer, deadline| {
                // A fresh segment contains one prelude frame.
                let record = RecordPlan::new(payload.len() as u64, 1)?;
                Ok((writer.reserve_append_capacity(record, deadline)?, deadline))
            })?;
        Ok(super::RotatedEncryptedWalAppend {
            runtime: self,
            payload,
            capacity,
            deadline,
        })
    }

    fn publish_authenticated_with_admission<T>(
        &mut self,
        ready: AuthenticatedEncryptedWalFreeze,
        deadline: Option<Deadline>,
        admit: impl FnOnce(&super::CurrentSegmentWriter, Option<Deadline>) -> Result<T>,
    ) -> Result<T> {
        let deadline = ready.deadline.into_iter().chain(deadline).min();
        self.publish_prepared_freeze_with_deadline(
            ready.prepared,
            deadline,
            Some(ready.parent),
            Some(ready.current),
            admit,
        )
    }

    fn publish_prepared_freeze_with_deadline<T>(
        &mut self,
        prepared: PreparedEncryptedWalFreeze,
        deadline: Option<Deadline>,
        authenticated_parent: Option<AuthenticatedManifestParent>,
        authenticated_current: Option<crate::encrypted_segment_files::AuthenticatedCurrent>,
        admit: impl FnOnce(&super::CurrentSegmentWriter, Option<Deadline>) -> Result<T>,
    ) -> Result<T> {
        // None cannot relax a deadline already attached to the prepared keys.
        let deadline = prepared.deadline.into_iter().chain(deadline).min();
        WalIo::with_optional_deadline(
            &self.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        )
        .check()?;
        let PreparedEncryptedWalFreeze {
            request,
            mut current,
            mut manifest,
            deadline: _,
        } = prepared;
        self.require_active()?;
        let exact_parent = self.owner_nonce == request.owner_nonce
            && self.manifest.generation == request.parent_generation
            && self.manifest.durable_head == request.parent_manifest_head
            && self.head == request.runtime_head
            && self.manifest.current.first_commit_seq <= self.head
            && manifest_model_fingerprint(&self.manifest)? == request.manifest_fingerprint
            && self
                .current
                .as_ref()
                .expect("checked active")
                .publication_fingerprint()
                == request.current_fingerprint;
        if !exact_parent {
            return Err(freeze_stale());
        }

        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        match deadline {
            Some(deadline) => {
                root.validate_disk_until(&self.database_dir, &self.resources.governor, deadline)?
            }
            None => root.validate_disk(&self.database_dir, &self.resources.governor)?,
        }
        let directory = self.database_dir.join("wal");
        let mut manifests = match authenticated_parent {
            Some(parent) => EncryptedManifestFiles::rebind_authenticated_parent(
                &directory,
                &self.resources.config,
                &self.resources.governor,
                &self.resources.memory,
                self.resources.provider.as_ref(),
                root,
                deadline,
                parent,
                &self.manifest,
            )?,
            None => {
                let (owner, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
                    &directory,
                    &self.resources.config,
                    &self.resources.governor,
                    &self.resources.memory,
                    self.resources.provider.as_ref(),
                    root,
                    deadline,
                )?;
                if manifest_model_fingerprint(&on_disk)? != request.manifest_fingerprint {
                    return Err(freeze_stale());
                }
                owner
            }
        };
        let segments = EncryptedSegmentFiles::new_with_deadline(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        let rechecked = authenticated_current
            .map(|proof| {
                segments.recheck_authenticated_current(
                    proof,
                    self.current.as_ref().expect("checked active"),
                    &self.manifest,
                )
            })
            .transpose()?;
        let expected_generation = request
            .parent_generation
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))?;
        let expected_first_seq = request
            .runtime_head
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        let seed = current.seed();
        if seed.generation != expected_generation
            || seed.first_commit_seq != expected_first_seq
            || !segments.admit_prepared_current(&mut current)?
            || !manifests.admit_prepared_next_publication(
                &mut manifest,
                &self.manifest,
                current.object_id(),
            )?
        {
            return Err(freeze_stale());
        }

        let admitted = admit(self.current.as_ref().expect("checked active"), deadline)?;
        WalIo::with_optional_deadline(
            &self.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        )
        .check()?;

        let live_current = self.current.take().ok_or_else(super::runtime_failed)?;
        let result = match rechecked {
            Some(proof) => segments.rotate_current_authenticated(
                live_current,
                &self.manifest,
                &mut manifests,
                (current, manifest),
                proof,
                &self.hooks,
            ),
            None => segments.rotate_current_prepared(
                live_current,
                &self.manifest,
                &mut manifests,
                super::ReplacementTransition::Rotate,
                (current, manifest),
                &self.hooks,
            ),
        };
        match result {
            Ok((replacement, next))
                if next.durable_head == self.head
                    && next.current.first_commit_seq == expected_first_seq
                    && shared_history_fingerprint(&next)? == request.history_fingerprint =>
            {
                self.manifest = next;
                self.current = Some(replacement);
                Ok(admitted)
            }
            Ok(_) => {
                self.failed = true;
                self.current = None;
                Err(corrupt(
                    "encrypted WAL prepared freeze changed history state",
                ))
            }
            Err(error) => {
                self.failed = true;
                self.current = None;
                Err(error)
            }
        }
    }
}

fn freeze_stale() -> StableError {
    let mut error = StableError::new(
        "ENCRYPTED_WAL_FREEZE_STALE",
        "encrypted WAL prepared freeze no longer matches its owner",
    );
    error.retryable = true;
    error
}
