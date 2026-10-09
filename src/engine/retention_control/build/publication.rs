use cognivium_index_api::ArtifactStore;
use cognivium_retention_api::RetentionWatermark;
use cognivium_retention_catalog::RetentionArtifactBinding;
use cognivium_retention_control_api::RetentionLifecycleState;

use super::super::{RetentionWriteReceipt, write};
use super::session::{BuildSession, run_engine};
use crate::engine::{lock_error, retention_runtime::runtime_error};
use crate::model::IntegrationOperation;
use crate::{Error, Result};

pub(super) fn phase_error() -> Error {
    Error::CodedConflict {
        code: "RETENTION_BUILD_PHASE".into(),
        message: "retention build phase is not available".into(),
    }
}
pub(super) fn lifecycle_error() -> Error {
    Error::CodedConflict {
        code: "RETENTION_LIFECYCLE_CONFLICT".into(),
        message: "retention generation is no longer the frozen Building generation".into(),
    }
}

impl BuildSession<'_> {
    fn check_building(&self) -> Result<()> {
        let state = self.db.state.read().map_err(lock_error)?;
        let current = state
            .catalog
            .retention_catalog
            .get(self.building.descriptor.generation)
            .map_err(runtime_error)?;
        if current.as_ref() != Some(&self.building) {
            return Err(lifecycle_error());
        }
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)
    }

    pub(super) fn publish(&mut self) -> Result<()> {
        if self.prepared.is_none() || self.verified.is_some() {
            return Err(phase_error());
        }
        self.recover_interrupted()?;
        let io = self.io.clone();
        run_engine(&io, || {
            self.verified = Some(
                self.prepared
                    .take()
                    .ok_or_else(phase_error)?
                    .publish_and_open(&self.db.artifact_store)
                    .map_err(runtime_error)?,
            );
            Ok(())
        })
    }

    /// Separate recovery ownership from rebuilding: completed physical moves
    /// remain observable even if the next phase cannot run.
    pub(super) fn recover_interrupted(&mut self) -> Result<()> {
        if self.prepared.is_none() || self.verified.is_some() {
            return Err(phase_error());
        }
        if self.recovery.is_some() {
            return Ok(());
        }
        let io = self.io.clone();
        run_engine(&io, || {
            {
                let _guard = self.db.try_lock_commit()?;
                self.check_building()?;
            }
            let present = self
                .work
                .with_budget(|budget| {
                    self.db
                        .artifact_store
                        .contains_with_budget(&self.seed.key, budget)
                })
                .map_err(runtime_error)?;
            if present {
                {
                    let _guard = self.db.try_lock_commit()?;
                    if self
                        .db
                        .integration_replay_for_request("system", self.key, &self.digest)?
                        .is_some()
                    {
                        return Err(lifecycle_error());
                    }
                    self.check_building()?;
                }
                let receipt = self
                    .prepared
                    .as_ref()
                    .ok_or_else(phase_error)?
                    .quarantine_interrupted_publication(&self.db.artifact_store)
                    .map_err(runtime_error)?;
                // Record the move before any later deadline check or rebuild.
                self.recovery = Some(receipt);
            }
            Ok(())
        })
    }

    pub(super) fn commit_ready(&mut self) -> Result<RetentionWriteReceipt> {
        if self.verified.is_none() || self.response_memory.is_none() {
            return Err(phase_error());
        }
        let transaction = run_engine(&self.io, || {
            let _guard = self.db.try_lock_commit()?;
            self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            if let Some(transaction) =
                self.db
                    .integration_replay_for_request("system", self.key, &self.digest)?
            {
                return Ok(transaction);
            }
            self.check_building()?;
            let source = self.source.as_ref().ok_or_else(phase_error)?;
            let verified = self.verified.as_ref().ok_or_else(phase_error)?;
            if source.authority() != &verified.proof().authority
                || !source
                    .shares_parent_memory(self.db.retention_runtime.factory_registry().memory())
                || source.authority().head != self.building.target_seq.0
                || !verified.opened().verification.full_artifact
            {
                return Err(Error::Conflict(
                    "retention verified source identity changed".into(),
                ));
            }
            let mut ready = self.building.clone();
            ready.state = RetentionLifecycleState::Ready;
            ready.watermark = RetentionWatermark {
                base_seq: ready.target_seq,
                delta_seq: ready.target_seq,
            };
            ready.artifact = Some(RetentionArtifactBinding {
                manifest_digest: verified.manifest().manifest_digest.clone(),
                total_bytes: verified.manifest().body.total_bytes,
                authority: verified.proof().authority.clone(),
                verification: verified.proof().verification,
                publication_digest: verified.proof().publication_digest.clone(),
            });
            self.db.commit_retention_command(
                self.key,
                self.scope,
                self.digest.clone(),
                IntegrationOperation::PublishRetentionGeneration { generation: ready },
                "retention.generation.build",
                "retention.generation.ready",
                self.building.descriptor.generation.0,
                self.deadline,
            )
        })?;
        write::receipt(
            transaction,
            RetentionLifecycleState::Ready,
            self.response_memory.take().ok_or_else(phase_error)?,
        )
    }
}
