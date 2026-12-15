//! Linear encrypted preparation. All artifact/provider/authority work is off Engine.
mod context;
mod existing_switch;
mod first_activation;
mod switch_record;
use super::*;
use crate::engine::retention_control::{RetentionCatchUpReceipt, catch_up_response};
use crate::engine::retention_runtime::{
    ActiveRetentionRuntime, OpenedRetentionCandidate, RetentionCandidateRequest,
    RetentionOperationPermit, open_encrypted_candidate, run_operation, runtime_error,
};
use cognivium_resource_governor::DeviceIoScopedOperation;
use cognivium_retention_control_api::{
    RetentionCatchUpRequest, RetentionCatchUpResponse, RetentionLifecycleState,
    RetentionSwitchLimits,
};
use context::Context;

pub(in crate::engine) struct CaughtUp<'a> {
    // Candidate/registry/physical leases drop before the original borrowed permit.
    candidate: OpenedRetentionCandidate,
    registry: Arc<ActiveRetentionRuntime>,
    context: Context,
    owner: &'a EncryptedDatabaseRuntime,
    work: ResourceBudget,
    io: DeviceIoScopedOperation,
    limits: RetentionSwitchLimits,
    revision: u64,
    response_memory: Option<MemoryReservation>,
    _permit: RetentionOperationPermit<'a>,
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn catch_up_retention_generation(
        &self,
        request: &RetentionCatchUpRequest,
        deadline: Deadline,
        response_memory: MemoryReservation,
    ) -> Result<CaughtUp<'_>> {
        let permit = self.retention_operations.try_acquire()?;
        let capture = self.capture_retention_catch_up(request, deadline)?;
        self.open_retention_session(request, response_memory, permit, capture)
    }

    fn open_retention_session<'a>(
        &'a self,
        request: &RetentionCatchUpRequest,
        response_memory: MemoryReservation,
        permit: RetentionOperationPermit<'a>,
        capture: (
            Context,
            CommitSeq,
            u64,
            ResourceBudget,
            DeviceIoScopedOperation,
        ),
    ) -> Result<CaughtUp<'a>> {
        let (mut context, head, revision, mut work, io) = capture;
        // NoActive creates only a temporary, prepaid read factory, never scratch/build services.
        let registry = match &context.active {
            Some(runtime) => runtime.clone(),
            None => retention_runtime::with_paged_defaults(
                context.config,
                self.retention_open.memory.clone(),
                self.retention_open.codecs.clone(),
                None,
            )?
            .into_shared()?,
        };
        context.bind_registry(&registry)?;
        let mut opening = context.config;
        opening.maximum_catch_up_commits = request.limits.maximum_tail_commits;
        let candidate = run_operation(&io, || {
            open_encrypted_candidate(
                RetentionCandidateRequest {
                    record: &context.record,
                    expected: context.expected,
                    durable_head: head,
                    config: opening,
                },
                &context.store,
                context.source.as_ref(),
                registry.factory_registry(),
                &mut work,
            )
        })?;
        context.snapshot_current(self, &registry, &work)?;
        Ok(CaughtUp {
            candidate,
            registry,
            context,
            owner: self,
            work,
            io,
            limits: request.limits,
            revision,
            response_memory: Some(response_memory),
            _permit: permit,
        })
    }
}

impl CaughtUp<'_> {
    #[cfg(test)]
    pub(in crate::engine) fn replace_origin_for_test(&mut self, foreign: &Self, field: usize) {
        match field {
            0 => self.context.replace_memory_for_test(&foreign.context),
            1 => self.context.source = foreign.context.source.clone(),
            2 => self.context.store = foreign.context.store.clone(),
            3 => self.context.active = foreign.context.active.clone(),
            4 => self.registry = foreign.registry.clone(),
            5 => self.context.record.provider_config[0] ^= 1,
            _ => unreachable!("named origin boundary"),
        }
    }

    pub(in crate::engine) fn advance(mut self) -> Result<Self> {
        let (head, revision) =
            self.context
                .snapshot_current(self.owner, &self.registry, &self.work)?;
        self.context.require_tail_limit(head, self.limits)?;
        run_operation(&self.io, || {
            self.candidate.advance(
                self.context.source.as_ref(),
                self.registry.factory_registry().memory(),
                head,
                self.limits.maximum_tail_commits,
                &mut self.work,
            )
        })?;
        self.context
            .snapshot_current(self.owner, &self.registry, &self.work)?;
        self.revision = revision;
        Ok(self)
    }

    pub(in crate::engine) fn response(&self) -> Result<RetentionCatchUpResponse> {
        catch_up_response(
            &self.candidate,
            self.revision,
            self.limits,
            &self.work,
            self.io.receipt().map_err(runtime_error)?,
        )
    }

    pub(in crate::engine) fn refresh_active(self) -> Result<RetentionCatchUpReceipt> {
        if self.context.record.state != RetentionLifecycleState::Active {
            return Err(conflict());
        }
        let mut caught = self.advance()?;
        let response = caught.response()?;
        let certified = run_operation(&caught.io, || {
            caught.candidate.certify_refresh(
                caught.context.source.as_ref(),
                caught.registry.factory_registry().memory(),
                &caught.work,
            )
        })?;
        // Both a refused new provider and a replaced old provider outlive Engine.
        let mut certified = Some(certified);
        let mut retired = None;
        let result = (|| {
            let inner = caught.owner.root_upgrade_guard()?;
            let (head, _) = caught.context.require_current_locked(
                caught.owner,
                &inner,
                &caught.registry,
                &caught.work,
            )?;
            if head.0 != response.observed_head || caught.context.active.is_none() {
                return Err(conflict());
            }
            let device = caught.io.seal().map_err(runtime_error)?;
            caught.work.check_deadline().map_err(runtime_error)?;
            if device.completed_write_bytes != 0 {
                return Err(conflict());
            }
            retired = Some(caught.registry.install_refreshed(&mut certified)?);
            Ok(RetentionCatchUpReceipt::new(
                RetentionCatchUpResponse {
                    device_read_bytes: device.completed_read_bytes,
                    device_write_bytes: device.completed_write_bytes,
                    device_metadata_operations: device.metadata_operations,
                    ..response
                },
                caught
                    .response_memory
                    .take()
                    .expect("prepaid catch-up response"),
            ))
        })();
        drop(retired);
        drop(certified);
        result
    }
}

fn conflict() -> Error {
    Error::CodedConflict {
        code: "RETENTION_CATCH_UP_LIFECYCLE".into(),
        message: "retention catch-up target lifecycle or identity changed".into(),
    }
}
