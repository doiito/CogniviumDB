use cognivium_retention_catalog::{RetentionActivation, RetentionLifecycleState};
use cognivium_types::Generation;

use super::super::write;
use super::*;
use crate::Result;
use crate::engine::retention_runtime::runtime_error;
use crate::engine::{integration_participant::IntegrationCommitParticipant, lock_error};
use crate::model::{DurableRecord, IntegrationOperation};

struct SwitchParticipant<'a> {
    candidate: Option<OpenedRetentionCandidate>,
    budget: &'a mut ResourceBudget,
    previous: Option<Generation>,
    retired: &'a mut Option<RetiredRetentionHandle>,
}

impl IntegrationCommitParticipant for SwitchParticipant<'_> {
    fn prepare(&mut self, db: &Database, record: &DurableRecord) -> Result<()> {
        let activation = activation(record)?;
        if activation.previous != self.previous {
            return Err(admission::conflict());
        }
        self.candidate
            .as_mut()
            .ok_or_else(admission::conflict)?
            .prepare_switch(
                record,
                db.retention_runtime.factory_registry().memory(),
                self.budget,
            )
    }

    fn synchronize(&mut self, db: &Database, record: &DurableRecord) -> Result<()> {
        let activation = activation(record)?;
        let state = db.state.read().map_err(lock_error)?;
        let active = state
            .catalog
            .retention_catalog
            .active()
            .map_err(runtime_error)?
            .ok_or_else(admission::conflict)?;
        if active.descriptor.generation != activation.current
            || active.watermark.delta_seq != CommitSeq(state.commit_seq)
            || state.commit_seq != record.commit_seq()
        {
            return Err(admission::conflict());
        }
        drop(state);
        let candidate = self.candidate.take().ok_or_else(admission::conflict)?;
        let certified = candidate.certify_switch(active, &db.storage)?;
        *self.retired = Some(
            db.retention_runtime
                .install_switched(certified, self.previous)?,
        );
        Ok(())
    }
}

fn activation(record: &DurableRecord) -> Result<&RetentionActivation> {
    match record {
        DurableRecord::Integration(record) => match &record.operation {
            IntegrationOperation::ActivateRetentionGeneration { activation }
            | IntegrationOperation::RollbackRetentionGeneration { activation } => Ok(activation),
            _ => Err(admission::conflict()),
        },
        _ => Err(admission::conflict()),
    }
}

impl SwitchSession<'_> {
    pub(super) fn commit(&mut self) -> Result<RetentionWriteReceipt> {
        let transaction = super::super::build::run_engine(&self.io, || {
            let _guard = self.db.try_lock_commit()?;
            self.budget.check_deadline().map_err(runtime_error)?;
            if let Some(transaction) =
                self.db
                    .integration_replay_for_request("system", self.key, &self.digest)?
            {
                return Ok(transaction);
            }
            let state = self.db.state.read().map_err(lock_error)?;
            let catalog = &state.catalog.retention_catalog;
            if catalog
                .read_status()
                .map_err(runtime_error)?
                .active_generation
                != self.request.expected_active.map(Generation)
                || catalog
                    .get(self.record.descriptor.generation)
                    .map_err(runtime_error)?
                    .as_ref()
                    != Some(&self.record)
            {
                return Err(admission::conflict());
            }
            let head = CommitSeq(state.commit_seq);
            let commit_seq = CommitSeq(
                state
                    .commit_seq
                    .checked_add(1)
                    .ok_or_else(admission::conflict)?,
            );
            drop(state);
            let mut candidate = self.candidate.take().ok_or_else(admission::conflict)?;
            candidate.advance(
                &self.db.storage,
                self.db.retention_runtime.factory_registry().memory(),
                head,
                self.request.limits.maximum_tail_commits,
                &mut self.budget,
            )?;
            let activation = RetentionActivation {
                previous: self.request.expected_active.map(Generation),
                current: self.record.descriptor.generation,
                commit_seq,
                verified_through: commit_seq,
            };
            let operation = if self.rollback {
                IntegrationOperation::RollbackRetentionGeneration { activation }
            } else {
                IntegrationOperation::ActivateRetentionGeneration { activation }
            };
            let deadline = self.budget.deadline();
            let mut participant = SwitchParticipant {
                candidate: Some(candidate),
                budget: &mut self.budget,
                previous: self.request.expected_active.map(Generation),
                retired: &mut self.retired,
            };
            self.db
                .commit_integration_with_participant(
                    "system",
                    self.key,
                    operation,
                    if self.rollback {
                        "retention.generation.rollback"
                    } else {
                        "retention.generation.activate"
                    },
                    if self.rollback {
                        "retention.generation.rolled_back"
                    } else {
                        "retention.generation.activated"
                    },
                    &write::aggregate(self.request.generation),
                    self.request.generation,
                    &self.scope.subject,
                    Some(self.digest.clone()),
                    Some(deadline),
                    Some(&mut participant),
                )
                .map(|(transaction, _)| transaction)
        })?;
        write::receipt(
            transaction,
            RetentionLifecycleState::Active,
            self.response_memory
                .take()
                .ok_or_else(admission::conflict)?,
        )
    }
}
