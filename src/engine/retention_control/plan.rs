//! Advisory bounded selection, never durable truth or an escaped claim.
use super::{
    Database, RetentionManageScope, build::run_engine, ensure_system, inspection, read_error, write,
};
use crate::engine::{persistence::corrupt_message, retention_runtime::runtime_error};
use crate::{Error, Result};
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactReclamationAvailability, ArtifactStore};
use cognivium_retention_catalog::{RETENTION_ROW_JSON_UPPER_BYTES, RetentionCatalogPageRequest};
use cognivium_retention_control_api::{
    RETENTION_PLAN_ENVELOPE_UPPER_BYTES, RETENTION_PLAN_ROW_JSON_UPPER_BYTES,
    RetentionLifecycleState, RetentionReclamationDisposition as Disposition,
    RetentionReclamationPlanRequest, RetentionReclamationPlanRow, RetentionTerminalKind,
};
use cognivium_types::{Generation, IndexId};

mod cursor;
mod receipt;
pub use receipt::RetentionReclamationPlanPage;

impl Database {
    pub fn plan_retention_reclamation(
        &self,
        tenant: &str,
        request: &RetentionReclamationPlanRequest,
        scope: &RetentionManageScope,
        caller: Deadline,
    ) -> Result<RetentionReclamationPlanPage> {
        ensure_system(tenant)?;
        request.validate().map_err(write::invalid)?;
        let candidates =
            inspection::configured_candidates(self, request.limits).ok_or_else(|| {
                Error::InvalidInput("retention plan exceeds configured limits".into())
            })?;
        let deadline = write::deadline(caller, request.limits.deadline_ms)?;
        let _input = self.reserve_retention_input(64 * 1024)?;
        let capacity = request.limit.min(request.maximum_examined).min(
            (request.maximum_output_bytes - RETENTION_PLAN_ENVELOPE_UPPER_BYTES - 1)
                / (RETENTION_PLAN_ROW_JSON_UPPER_BYTES + 1),
        );
        let memory = self.reserve_retention_input(
            capacity * std::mem::size_of::<RetentionReclamationPlanRow>() + 1024,
        )?;
        let (catalog, current_head) = {
            let state = self.state.try_read().map_err(inspection::state_error)?;
            (state.catalog.retention_catalog.clone(), state.commit_seq)
        };
        let position = cursor::decode(request.continuation.as_deref())?;
        let head = position
            .as_ref()
            .map_or(current_head, |position| position.observed_head);
        let scope_digest = cursor::scope_digest(scope, request, head);
        let after = position
            .as_ref()
            .map(|position| catalog.resume_scoped_cursor(&position.cursor, &scope_digest))
            .transpose()
            .map_err(read_error)?;
        let mut work = ResourceBudget::new(
            candidates,
            request.limits.maximum_logical_io_bytes,
            deadline,
        );
        let metadata = catalog
            .page(
                RetentionCatalogPageRequest {
                    after: after.as_ref(),
                    state: None,
                    limit: capacity,
                    maximum_examined: request.maximum_examined,
                    maximum_encoded_bytes: 1 + capacity * (RETENTION_ROW_JSON_UPPER_BYTES + 1),
                },
                &self.retention_read_memory,
                &mut work,
            )
            .map_err(read_error)?;
        let revision = metadata.revision();
        let mut rows = Vec::new();
        rows.try_reserve_exact(capacity)
            .map_err(|_| allocation_error())?;
        if rows.capacity() > capacity {
            return Err(allocation_error());
        }
        for metadata in metadata.rows() {
            let expected = match request.operation {
                RetentionTerminalKind::ReclaimRetired => RetentionLifecycleState::Retired,
                RetentionTerminalKind::DiscardFailed => RetentionLifecycleState::Failed,
            };
            let disposition = if metadata.state != expected {
                Disposition::IncompatibleLifecycle
            } else if expected == RetentionLifecycleState::Retired {
                let age = metadata
                    .retired_at
                    .and_then(|at| head.checked_sub(at))
                    .ok_or_else(|| {
                        corrupt_message("retired plan member has no valid retirement head")
                    })?;
                if age < request.minimum_retired_commits {
                    Disposition::GracePending
                } else {
                    Disposition::Eligible
                }
            } else {
                Disposition::Eligible
            };
            rows.push(RetentionReclamationPlanRow {
                generation: metadata.generation,
                state: metadata.state,
                retired_at: metadata.retired_at,
                artifact_bytes: metadata.artifact_bytes,
                disposition,
            });
        }
        let ids: Vec<Generation> = rows
            .iter()
            .filter(|row| row.disposition == Disposition::Eligible)
            .map(|row| Generation(row.generation))
            .collect();
        let mut bindings: Vec<(Generation, Option<Digest>)> = Vec::new();
        bindings
            .try_reserve_exact(ids.len())
            .map_err(|_| allocation_error())?;
        if !ids.is_empty() {
            work.consume_candidates(ids.len()).map_err(runtime_error)?;
            catalog
                .try_visit_selected_bindings(&ids, |id, digest| -> Result<()> {
                    bindings.push((id, digest.cloned()));
                    Ok(())
                })
                .map_err(read_error)??;
        }
        if catalog.read_status().map_err(read_error)?.summary.revision != revision {
            return Err(cursor::conflict());
        }
        let io = inspection::observe_io(self, request.limits, deadline, true)?;
        run_engine(&io, || {
            for (generation, digest) in &bindings {
                work.check_deadline().map_err(runtime_error)?;
                let index = rows
                    .binary_search_by_key(&generation.0, |row| row.generation)
                    .expect("selected original row");
                let Some(digest) = digest else {
                    if request.operation == RetentionTerminalKind::ReclaimRetired {
                        return Err(corrupt_message(
                            "retired plan member has no artifact binding",
                        ));
                    }
                    continue;
                };
                let key = ArtifactKey {
                    index_id: IndexId::parse(
                        crate::engine::retention_runtime::RETENTION_ARTIFACT_INDEX_ID,
                    )
                    .map_err(runtime_error)?,
                    generation: *generation,
                };
                if self
                    .artifact_store
                    .probe_reclamation(&key, digest, &mut work)
                    .map_err(runtime_error)?
                    == ArtifactReclamationAvailability::Busy
                {
                    rows[index].disposition = Disposition::Busy;
                }
            }
            Ok(())
        })?;
        work.check_deadline().map_err(runtime_error)?;
        if catalog.read_status().map_err(read_error)?.summary.revision != revision {
            return Err(cursor::conflict());
        }
        let continuation = metadata
            .continuation()
            .map(|after| {
                catalog
                    .export_scoped_cursor(after, &scope_digest)
                    .map(|cursor| {
                        cognivium_retention_control_api::RetentionReclamationContinuation {
                            cursor,
                            observed_head: head,
                        }
                    })
            })
            .transpose()
            .map_err(read_error)?;
        let device = io.seal().map_err(runtime_error)?;
        Ok(receipt::make(
            request,
            rows,
            revision,
            head,
            metadata.examined(),
            continuation,
            device,
            memory,
        ))
    }
}
fn allocation_error() -> Error {
    Error::Backpressure {
        code: "RETENTION_PLAN_MEMORY".into(),
        message: "reclamation plan working allocation is unavailable".into(),
    }
}

#[cfg(test)]
mod tests;
