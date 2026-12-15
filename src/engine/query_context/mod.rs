//! Data authorization, separate from management and host health observation.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_hook_ir::{HookInput, QueryDecision, RuleStamp, Stage};
use cognivium_policy::{EvaluationBudget, ObjectKind, RequestContext, ResourceView};
use cognivium_policy_floor::directory::{CachedAnchorState, DirectorySecurityAnchors};
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoScopedOperation};
mod derived;
mod evidence;
pub(in crate::engine) use evidence::GovernedEvidenceRead;
mod identity;
mod object;
mod observation;
mod relationship;
mod resource;
mod response;
#[cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "ADR-0711 S4c adapter precedes the native review queue B"
    )
)]
pub(in crate::engine) mod review_directory;
mod wire;
mod work;
pub(crate) use derived::{DerivedRelationshipCandidate, MAXIMUM_DERIVED_RELATIONSHIP_BATCH};
pub(crate) use wire::{AuthorizedPointWire, AuthorizedQueryPageWire, AuthorizedQueryWire};
use work::QueryWork;
#[cfg(test)]
mod tests;
pub use identity::{
    QueryIdentityAuthority, QueryIdentityGrant, QueryIdentityVerifier, SecurityQueryPrincipal,
};
pub use object::{AuthorizedQueryObject, QueryObjectAuthorizationDecision};
pub use observation::AuthorizedObservation;
pub use relationship::{
    AuthorizedContradictionRelation, AuthorizedQueryRelationship,
    QueryRelationshipAuthorizationDecision, QueryRelationshipDecision,
};
pub use resource::AuthorizedResource;
pub(crate) use response::AuthorizedQueryPageWitness;
pub use response::AuthorizedQueryResponse;

#[derive(Debug, Clone, Copy)]
pub struct SecurityQueryOptions {
    pub snapshot_seq: Option<u64>,
    pub deadline: Deadline,
    pub maximum_memory_bytes: usize,
    pub maximum_payload_bytes: usize,
    pub maximum_io_bytes: u64,
    pub maximum_candidates: usize,
    pub maximum_policy_steps: u64,
    pub maximum_rows: usize,
}
impl SecurityQueryOptions {
    pub fn bounded(deadline: Deadline) -> Self {
        Self {
            snapshot_seq: None,
            deadline,
            maximum_memory_bytes: 64 * 1024 * 1024,
            maximum_payload_bytes: 256 * 1024,
            maximum_io_bytes: 64 * 1024 * 1024,
            maximum_candidates: 65_536,
            maximum_policy_steps: 65_536,
            maximum_rows: 1000,
        }
    }

    /// Use the caller's already-bounded query row limit for a query endpoint.
    ///
    /// The security context still enforces the hard 10,000-row ceiling during
    /// construction. Keeping this separate from [`Self::bounded`] preserves
    /// the conservative default for point reads and direct library callers.
    pub fn bounded_query(deadline: Deadline, maximum_rows: usize) -> Self {
        let mut options = Self::bounded(deadline);
        options.maximum_rows = maximum_rows;
        options
    }
}
pub struct SecurityQueryContext {
    witness: Arc<Witness>,
    memory: SharedMemoryBudget,
    work: QueryWork,
    evaluation: EvaluationBudget,
    snapshot: u64,
    maximum_payload_bytes: usize,
    remaining_rows: usize,
}
pub(in crate::engine) struct QueryHookConstraint {
    pub maximum_rows: usize,
    pub primary_id_prefix: Option<String>,
    pub audit_stamp: Option<RuleStamp>,
}
struct Witness {
    principal: SecurityQueryPrincipal,
    policy: ObjectPolicyLease,
    security: ObjectSecurityState,
    authority: ObjectSecurityAnchorAuthority,
    source: Arc<DirectorySecurityAnchors>,
    source_receipt: CachedAnchorState,
    control: Option<object_policy::ControlQueryBinding>,
    memory: SharedMemoryBudget,
    maximum_payload_bytes: usize,
    authorization_head: u64,
    hook_stamp: Option<RuleStamp>,
    query_hook_enforced: std::sync::atomic::AtomicBool,
    io: DeviceIoScopedOperation,
    deadline: Deadline,
    _owner: MemoryReservation,
}
impl Witness {
    fn verify(&self, db: &Database) -> Result<()> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.principal.check()?;
        if self.policy.security_state(db)? != self.security {
            return Err(Error::Forbidden);
        }
        self.verify_source(db)?;
        self.principal.check()?;
        // A live identity verifier may yield to a writer. Recheck the original
        // floor after it returns, including failure followed by same-head recovery.
        self.verify_source(db)?;
        self.policy.security_state(db)?;
        if self
            .query_hook_enforced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let state = db.state.read().map_err(lock_error)?;
            if hook_rules::query_stamp(&state, &self.principal.tenant)? != self.hook_stamp {
                return Err(Error::Forbidden);
            }
        }
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    fn verify_source(&self, db: &Database) -> Result<()> {
        self.source_receipt
            .verify_current(
                &self.source,
                &self.principal.tenant,
                Instant::now() + self.deadline.remaining(),
            )
            .map_err(object_policy::data_floor_error)?;
        if let Some(control) = &self.control {
            control.verify(db, self.deadline)?;
        } else {
            db.check_current_object_security_anchor(
                &self.principal.tenant,
                &self.authority,
                &self.source,
                self.deadline,
            )?;
        }
        Ok(())
    }
}
impl Drop for Witness {
    fn drop(&mut self) {
        let _ = self.io.seal();
    }
}
impl std::fmt::Debug for SecurityQueryContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityQueryContext")
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}
impl SecurityQueryContext {
    /// Identity adapter digest; final plan/cache keys must also bind native
    /// security, selected generations and the complete request scope.
    pub fn identity_context_digest(&self) -> [u8; 32] {
        self.witness.principal.context_digest
    }

    pub(in crate::engine) fn audit_subject(&self) -> &str {
        &self.witness.principal.subject
    }

    pub(in crate::engine) fn audit_tenant(&self) -> &str {
        &self.witness.principal.tenant
    }

    pub(in crate::engine) fn audit_deadline(&self) -> Deadline {
        self.witness.deadline
    }

    pub(in crate::engine) fn verify_audit(&self, database: &Database) -> Result<()> {
        scoped(&self.witness.io, || self.witness.verify(database))
    }

    pub(crate) fn governed_page_identity(&self, database: &Database) -> Result<(String, [u8; 32])> {
        scoped(&self.witness.io, || self.witness.verify(database))?;
        let mut identity = self.witness.principal.context_digest;
        if let Some(stamp) = self.witness.hook_stamp {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"cognivium.query-hook-page.v1\0");
            hasher.update(&identity);
            hasher.update(&stamp.generation.to_le_bytes());
            hasher.update(&stamp.digest);
            identity = *hasher.finalize().as_bytes();
        }
        Ok((self.witness.principal.tenant.clone(), identity))
    }

    pub(in crate::engine) fn constrain_query(
        &self,
        database: &Database,
        maximum: usize,
    ) -> Result<QueryHookConstraint> {
        self.witness
            .query_hook_enforced
            .store(true, std::sync::atomic::Ordering::Release);
        scoped(&self.witness.io, || self.witness.verify(database))?;
        let state = database.state.read().map_err(lock_error)?;
        let now = u64::try_from(now_millis()).map_err(|_| Error::Forbidden)?;
        let Some(rule) = state
            .hooks
            .current(&self.witness.principal.tenant, Stage::Query, now)
            .map_err(hook_rules::admission_error)?
        else {
            return Ok(QueryHookConstraint {
                maximum_rows: maximum,
                primary_id_prefix: None,
                audit_stamp: None,
            });
        };
        let mut input = HookInput::new(&self.witness.principal.tenant);
        input.subject = Some(&self.witness.principal.subject);
        input.purpose = self.witness.principal.grant.purpose.as_deref();
        input.workspace = self.witness.principal.grant.workspace.as_deref();
        let maximum = u32::try_from(maximum)
            .map_err(|_| Error::InvalidInput("query row bound is invalid".into()))?;
        let mut fuel = 65;
        let decision = rule
            .query_decision(&input, maximum, self.witness.deadline, now, &mut fuel)
            .map_err(hook_rules::admission_error)?;
        let (maximum_rows, primary_id_prefix, audit_stamp) = match decision {
            QueryDecision::Execute {
                maximum_rows,
                primary_id_prefix,
            } => (maximum_rows, primary_id_prefix, None),
            QueryDecision::AuditRequired {
                maximum_rows,
                primary_id_prefix,
            } => (
                maximum_rows,
                primary_id_prefix,
                Some(
                    state
                        .hooks
                        .stamp(&self.witness.principal.tenant, Stage::Query)
                        .ok_or(Error::Forbidden)?,
                ),
            ),
        };
        Ok(QueryHookConstraint {
            maximum_rows: usize::try_from(maximum_rows)
                .map_err(|_| Error::InvalidInput("query row bound is invalid".into()))?,
            primary_id_prefix: primary_id_prefix.map(str::to_owned),
            audit_stamp,
        })
    }

    pub(super) fn bind_hook_plan_trace(&self, trace: &mut QueryPlanTrace) {
        if let Some(stamp) = self.witness.hook_stamp {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"cognivium.query-hook-plan.v1\0");
            hasher.update(trace.plan_digest.as_bytes());
            hasher.update(&stamp.generation.to_le_bytes());
            hasher.update(&stamp.digest);
            trace.plan_digest = format!("blake3:{}", hasher.finalize().to_hex());
        }
    }

    pub(crate) fn governed_page_ttl(&self) -> Duration {
        self.witness.deadline.remaining()
    }

    pub(super) fn governed_query_scope(
        &self,
        database: &Database,
        maximum_rows: usize,
        requested_deadline: Duration,
    ) -> Result<(String, u64, Duration)> {
        scoped(&self.witness.io, || self.witness.verify(database))?;
        if maximum_rows == 0 || maximum_rows > self.remaining_rows {
            return Err(Error::Backpressure {
                code: "SECURITY_QUERY_ROWS".into(),
                message: "query row allowance exhausted".into(),
            });
        }
        Ok((
            self.witness.principal.tenant.clone(),
            self.snapshot,
            requested_deadline.min(self.witness.deadline.remaining()),
        ))
    }

    pub(super) fn finish_governed_query(
        &mut self,
        database: &Database,
        response: QueryResponse,
    ) -> Result<AuthorizedQueryResponse> {
        if response.rows.len() > self.remaining_rows {
            return Err(Error::Backpressure {
                code: "SECURITY_QUERY_ROWS".into(),
                message: "query row allowance exhausted".into(),
            });
        }
        scoped(&self.witness.io, || self.witness.verify(database))?;
        self.remaining_rows -= response.rows.len();
        Ok(AuthorizedQueryResponse {
            response,
            witness: self.witness.clone(),
        })
    }

    pub(super) fn reserve_governed_query_scratch(&self, bytes: usize) -> Result<MemoryReservation> {
        self.memory.reserve(bytes).map_err(budget_error)
    }

    pub(super) fn grow_governed_query_scratch(
        &self,
        owner: &mut MemoryReservation,
        bytes: usize,
    ) -> Result<()> {
        owner.grow(bytes).map_err(budget_error)
    }
}
fn scoped<T>(io: &DeviceIoScopedOperation, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    io.run(|| Ok(operation())).map_err(budget_error)?
}
fn budget_error(error: cognivium_common::StableError) -> Error {
    if error.code.contains("DEADLINE") {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: "SECURITY_QUERY_BUDGET".into(),
            message: "security query budget unavailable".into(),
        }
    }
}
impl Database {
    pub(crate) fn retain_query_identity(&self) -> Result<MemoryReservation> {
        self.retain_query_security_metadata(64 * 1024)
    }
    pub(crate) fn retain_query_security_metadata(&self, bytes: usize) -> Result<MemoryReservation> {
        self.query_result_memory
            .bounded_child(bytes)?
            .reserve(bytes)
            .map_err(budget_error)
    }

    pub fn security_query_context(
        &self,
        principal: SecurityQueryPrincipal,
        authority: ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        options: SecurityQueryOptions,
    ) -> Result<SecurityQueryContext> {
        self.security_query_context_bound(principal, authority, source, options, None)
    }

    pub fn security_query_context_with_control(
        &self,
        principal: SecurityQueryPrincipal,
        control: Arc<ObjectSecurityAnchorControl>,
        options: SecurityQueryOptions,
    ) -> Result<SecurityQueryContext> {
        principal.check()?;
        let deadline = options.deadline.min(principal.grant.expires_at);
        if deadline.remaining() > Duration::from_secs(30) {
            return Err(Error::InvalidInput(
                "security query deadline is invalid".into(),
            ));
        }
        let binding = control.query_binding(self, &principal.tenant, deadline)?;
        self.security_query_context_bound(
            principal,
            binding.authority()?,
            binding.source(),
            options,
            Some(binding),
        )
    }

    fn security_query_context_bound(
        &self,
        principal: SecurityQueryPrincipal,
        authority: ObjectSecurityAnchorAuthority,
        source: Arc<DirectorySecurityAnchors>,
        options: SecurityQueryOptions,
        control: Option<object_policy::ControlQueryBinding>,
    ) -> Result<SecurityQueryContext> {
        principal.check()?;
        let deadline = options.deadline.min(principal.grant.expires_at);
        if options.maximum_rows == 0
            || options.maximum_candidates == 0
            || options.maximum_policy_steps == 0
            || options.maximum_policy_steps > 65_536
            || options.maximum_candidates > 65_536
            || options.maximum_io_bytes == 0
            || options.maximum_io_bytes > 256 * 1024 * 1024
            || options.maximum_rows > 10_000
            || options.maximum_payload_bytes == 0
            || options.maximum_payload_bytes.checked_mul(64).is_none()
            || deadline.remaining() > Duration::from_secs(30)
        {
            return Err(Error::InvalidInput(
                "security query bounds are invalid".into(),
            ));
        }
        if !principal.grant.capabilities.contains("resource.read") {
            return Err(Error::Forbidden);
        }
        let memory = self
            .query_result_memory
            .bounded_child(options.maximum_memory_bytes)?;
        let owner = memory.reserve(256 * 1024).map_err(budget_error)?;
        let io = self
            .resource_governor
            .device_io()
            .observe_scoped_read_operation(
                self.resource_governor.retained_memory(),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: options.maximum_io_bytes,
                    maximum_metadata_operations: options.maximum_candidates as u64,
                },
                deadline,
            )
            .map_err(budget_error)?;
        let mut work = ResourceBudget::new(
            options.maximum_candidates,
            options.maximum_io_bytes,
            deadline,
        );
        let (policy, security, source_receipt, snapshot, authorization_head, hook_stamp) =
            scoped(&io, || {
                if let Some(binding) = &control {
                    binding.verify(self, deadline)?;
                } else {
                    self.check_current_object_security_anchor(
                        &principal.tenant,
                        &authority,
                        &source,
                        deadline,
                    )?;
                }
                let policy = self
                    .load_object_policy_for_query(
                        &principal.tenant,
                        deadline,
                        Some(&mut work),
                        &memory,
                    )?
                    .ok_or(Error::Forbidden)?;
                let security = policy.security_state(self)?;
                let observed = source
                    .cached_anchor_state(&principal.tenant, Instant::now() + deadline.remaining())
                    .map_err(object_policy::data_floor_error)?;
                let state = self.object_policy_state()?;
                let authorization_head = state.commit_seq;
                let hook_stamp = state.hooks.stamp(&principal.tenant, Stage::Query);
                let snapshot = options.snapshot_seq.unwrap_or(state.commit_seq);
                if snapshot > state.commit_seq {
                    return Err(Error::InvalidInput("snapshot exceeds current head".into()));
                }
                Ok((
                    policy,
                    security,
                    observed,
                    snapshot,
                    authorization_head,
                    hook_stamp,
                ))
            })?;
        let work = QueryWork::new(work, &memory).map_err(budget_error)?;
        let witness = Arc::new(Witness {
            principal,
            policy,
            security,
            authority,
            source,
            source_receipt,
            control,
            memory: memory.clone(),
            maximum_payload_bytes: options.maximum_payload_bytes,
            authorization_head,
            hook_stamp,
            query_hook_enforced: std::sync::atomic::AtomicBool::new(false),
            io,
            deadline,
            _owner: owner,
        });
        scoped(&witness.io, || witness.verify(self))?;
        Ok(SecurityQueryContext {
            witness,
            memory,
            work,
            evaluation: EvaluationBudget::new(
                options.maximum_policy_steps,
                Instant::now() + deadline.remaining(),
            ),
            snapshot,
            maximum_payload_bytes: options.maximum_payload_bytes,
            remaining_rows: options.maximum_rows,
        })
    }
}
