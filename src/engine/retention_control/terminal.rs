//! Explicit terminal sets; durable truth and physical compensation stay shared.
use cognivium_common::{Deadline, ResourceBudget, stream_io::DigestWriter};
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoScopedOperation};
use cognivium_retention_catalog::RetentionLifecycleState;
use cognivium_retention_control_api::{
    RetentionDiscardFailedRequest, RetentionInspectionLimits, RetentionReclaimRequest,
    RetentionTerminalKind,
};
use cognivium_types::{CommitSeq, Generation};

use super::{Database, RetentionManageScope, write};
use crate::engine::{persistence::next_sequence, retention_runtime::runtime_error};
use crate::model::{IntegrationOperation, ManagedWriteResponse};
use crate::{Error, Result};

mod receipt;
mod replay;
pub use receipt::{RetentionTerminalProgress, RetentionTerminalReceipt};

#[derive(Clone, Copy)]
struct Command<'a> {
    kind: RetentionTerminalKind,
    generations: &'a [u64],
    revision: u64,
    minimum_age: u64,
    limits: RetentionInspectionLimits,
}

impl Database {
    pub fn reclaim_retention_generations(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionReclaimRequest,
        scope: &RetentionManageScope,
        caller: Deadline,
    ) -> Result<RetentionTerminalReceipt> {
        request.validate().map_err(write::invalid)?;
        self.terminal_retention(
            tenant,
            key,
            Command {
                kind: RetentionTerminalKind::ReclaimRetired,
                generations: &request.generations,
                revision: request.expected_catalog_revision,
                minimum_age: request.minimum_retired_commits,
                limits: request.limits,
            },
            scope,
            caller,
        )
    }

    pub fn discard_failed_retention_generations(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionDiscardFailedRequest,
        scope: &RetentionManageScope,
        caller: Deadline,
    ) -> Result<RetentionTerminalReceipt> {
        request.validate().map_err(write::invalid)?;
        self.terminal_retention(
            tenant,
            key,
            Command {
                kind: RetentionTerminalKind::DiscardFailed,
                generations: &request.generations,
                revision: request.expected_catalog_revision,
                minimum_age: 0,
                limits: request.limits,
            },
            scope,
            caller,
        )
    }

    fn terminal_retention(
        &self,
        tenant: &str,
        key: &str,
        command: Command<'_>,
        scope: &RetentionManageScope,
        caller: Deadline,
    ) -> Result<RetentionTerminalReceipt> {
        write::validate_identity(tenant, key)?;
        let config = self.config.retention_runtime;
        let limits = command.limits;
        let candidates =
            usize::try_from(limits.maximum_candidates).map_err(|_| invalid_limits())?;
        if limits.deadline_ms > config.open_timeout_millis
            || candidates > config.open_candidate_budget
            || limits.maximum_logical_io_bytes > config.open_io_budget_bytes
            || limits.maximum_device_io_bytes > config.open_io_budget_bytes
            || limits.maximum_metadata_operations > config.open_candidate_budget as u64
        {
            return Err(invalid_limits());
        }
        let deadline = write::deadline(caller, limits.deadline_ms)?;
        let _input = self.reserve_retention_input(4 * replay::MAX_REPLAY_BYTES + 16 * 1024)?;
        let response_memory = self.reserve_retention_input(16 * 1024)?;
        let mut hash = DigestWriter::default();
        serde_json::to_writer(
            &mut hash,
            &(
                command.kind,
                command.generations,
                command.revision,
                command.minimum_age,
                limits,
            ),
        )
        .map_err(|_| Error::InvalidInput("terminal request cannot be encoded".into()))?;
        let digest = write::digest(
            scope,
            b"terminal-set",
            &[&hash.finish().0],
            limits.deadline_ms,
        );
        let _guard = self.try_lock_commit()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let replay = self.integration_replay_for_request(tenant, key, &digest)?;
        let mut work = ResourceBudget::new(candidates, limits.maximum_logical_io_bytes, deadline);
        if let Some(transaction) = replay {
            // Replay comes before CAS, lifecycle and expensive-operation admission.
            let io = self.terminal_io(limits, deadline, true)?;
            let generations = super::build::run_engine(&io, || {
                replay::original_generations(self, key, &digest, command, &transaction, &mut work)
            })?;
            let device = io.seal().map_err(runtime_error)?;
            return receipt::make(
                transaction,
                command.kind,
                generations,
                None,
                device,
                response_memory,
            );
        }
        let _permit = self.retention_runtime.try_admit_operation()?;
        work.consume_candidates(command.generations.len())
            .map_err(runtime_error)?;
        let state = self.state.try_read().map_err(state_error)?;
        let catalog = &state.catalog.retention_catalog;
        if catalog.summary().map_err(runtime_error)?.revision != command.revision {
            return Err(conflict("retention catalog revision changed"));
        }
        let ids: Vec<Generation> = command
            .generations
            .iter()
            .copied()
            .map(Generation)
            .collect();
        for id in &ids {
            work.check_deadline().map_err(runtime_error)?;
            let metadata = catalog
                .metadata(*id)
                .map_err(runtime_error)?
                .ok_or(Error::NotFound)?;
            let expected = match command.kind {
                RetentionTerminalKind::ReclaimRetired => RetentionLifecycleState::Retired,
                RetentionTerminalKind::DiscardFailed => RetentionLifecycleState::Failed,
            };
            if metadata.state != expected {
                return Err(conflict(
                    "terminal generation has an incompatible lifecycle",
                ));
            }
            if command.kind == RetentionTerminalKind::ReclaimRetired
                && metadata
                    .retired_at
                    .and_then(|seq| state.commit_seq.checked_sub(seq))
                    .is_none_or(|age| age < command.minimum_age)
            {
                return Err(conflict(
                    "retired generation has not reached its commit grace",
                ));
            }
        }
        let seq = CommitSeq(next_sequence(&state)?);
        let operation = match command.kind {
            RetentionTerminalKind::ReclaimRetired => {
                IntegrationOperation::ReclaimRetentionGenerations {
                    reclamation: catalog
                        .prepare_reclamation(&ids, seq)
                        .map_err(runtime_error)?,
                }
            }
            RetentionTerminalKind::DiscardFailed => {
                IntegrationOperation::DiscardFailedRetentionGenerations {
                    discard: catalog
                        .prepare_failed_discard(&ids, seq)
                        .map_err(runtime_error)?,
                }
            }
        };
        drop(state);
        let io = self.terminal_io(limits, deadline, false)?;
        let (action, event, aggregate) = match command.kind {
            RetentionTerminalKind::ReclaimRetired => (
                "retention.generation.reclaim",
                "retention.generation.reclaimed",
                "retention-reclamation",
            ),
            RetentionTerminalKind::DiscardFailed => (
                "retention.generation.discard_failed",
                "retention.generation.failed_discarded",
                "retention-failed-discard",
            ),
        };
        // Once common commit has applied durable truth, a late scope expiry can
        // leave physical debt but cannot erase the known logical receipt.
        let mut committed = None;
        let observed = io.run(|| {
            committed = Some(self.commit_integration_with_resources(
                "system",
                key,
                operation,
                action,
                event,
                aggregate,
                ids.len() as u64,
                &scope.subject,
                Some(digest),
                Some(deadline),
                None,
                Some(&mut work),
            ));
            Ok(())
        });
        let (transaction, physical) = match committed {
            Some(result) => result?,
            None => {
                return Err(runtime_error(
                    observed.expect_err("unstarted scope must fail"),
                ));
            }
        };
        if !self.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_RECLAMATION_RECOVERY".into(),
                message: "durable terminal transition requires recovery".into(),
            });
        }
        let device = io.seal().map_err(runtime_error)?;
        receipt::make(
            transaction,
            command.kind,
            command.generations.to_vec(),
            Some(physical),
            device,
            response_memory,
        )
    }

    fn terminal_io(
        &self,
        limits: RetentionInspectionLimits,
        deadline: Deadline,
        readonly: bool,
    ) -> Result<DeviceIoScopedOperation> {
        let device = self.resource_governor.device_io();
        let memory = self.retention_runtime.factory_registry().memory();
        let limits = DeviceIoOperationLimits {
            maximum_admitted_data_bytes: limits.maximum_device_io_bytes,
            maximum_metadata_operations: limits.maximum_metadata_operations,
        };
        if readonly {
            device.observe_scoped_read_operation(memory, limits, deadline)
        } else {
            device.observe_scoped_operation(memory, limits, deadline)
        }
        .map_err(runtime_error)
    }
}

fn invalid_limits() -> Error {
    Error::InvalidInput("retention terminal request exceeds configured limits".into())
}
fn conflict(message: &str) -> Error {
    Error::CodedConflict {
        code: "RETENTION_TERMINAL_CONFLICT".into(),
        message: message.into(),
    }
}
fn state_error<T>(error: std::sync::TryLockError<T>) -> Error {
    match error {
        std::sync::TryLockError::WouldBlock => Error::Backpressure {
            code: "RETENTION_TERMINAL_BUSY".into(),
            message: "database state is busy".into(),
        },
        std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
            code: "RETENTION_TERMINAL_POISONED".into(),
            message: "database state is poisoned".into(),
        },
    }
}

#[cfg(test)]
mod tests;
