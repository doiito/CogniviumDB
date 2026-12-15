//! Fixed native metadata/pins. Host locks never survive policy or provider I/O.
use super::*;
use cognivium_common::MemoryReservation;
use cognivium_policy_floor::directory::AnchorState;
use cognivium_resource_governor::ResourceGovernor;

pub(in crate::engine) const CAPTURE_BYTES: usize = 4096;

#[derive(Clone, Copy)]
pub(in crate::engine) struct SecurityAnchorResources<'a> {
    pub instance: &'a Arc<instance::DatabaseInstance>,
    pub governor: &'a ResourceGovernor,
    pub config: &'a DatabaseConfig,
    pub runtime: &'a DatabaseRuntime,
}

pub(in crate::engine) trait SecurityAnchorHost {
    fn anchor_resources(&self) -> SecurityAnchorResources<'_>;
    fn anchor_writable(&self) -> Result<()>;
    fn anchor_head(&self, tenant: &str, deadline: Deadline) -> Result<NativeSecurityHead>;
    fn capture_anchor(&self, tenant: &str, deadline: Deadline) -> Result<CapturedSecurityHead>;
    fn anchor_query_metadata(&self, bytes: usize) -> Result<MemoryReservation>;
    fn anchor_published(&self);
    fn anchor_health_observed(&self) {}
}

impl<T: SecurityAnchorHost + ?Sized> SecurityAnchorHost for Arc<T> {
    fn anchor_resources(&self) -> SecurityAnchorResources<'_> {
        self.as_ref().anchor_resources()
    }
    fn anchor_writable(&self) -> Result<()> {
        self.as_ref().anchor_writable()
    }
    fn anchor_head(&self, tenant: &str, deadline: Deadline) -> Result<NativeSecurityHead> {
        self.as_ref().anchor_head(tenant, deadline)
    }
    fn capture_anchor(&self, tenant: &str, deadline: Deadline) -> Result<CapturedSecurityHead> {
        self.as_ref().capture_anchor(tenant, deadline)
    }
    fn anchor_query_metadata(&self, bytes: usize) -> Result<MemoryReservation> {
        self.as_ref().anchor_query_metadata(bytes)
    }
    fn anchor_published(&self) {
        self.as_ref().anchor_published();
    }
    fn anchor_health_observed(&self) {
        self.as_ref().anchor_health_observed();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct NativeSecurityHead {
    pub(super) mark: Option<catalog::Watermark>,
    pub(super) security: Option<ObjectSecurityState>,
    pub(super) authority: Option<[u8; 32]>,
    pub(super) epoch: Option<ObjectSecurityState>,
}
pub(in crate::engine) struct CapturedSecurityHead {
    pub(super) native: NativeSecurityHead,
    pub(super) snapshot: Box<dyn authority::AuthorityReadSnapshot>,
    _frame: MemoryReservation,
}
impl NativeSecurityHead {
    pub(in crate::engine) fn from_state(state: &State, tenant: &str) -> Result<Self> {
        Ok(Self {
            mark: state.object_policies.watermark(tenant)?,
            security: state.object_policies.security_state(tenant)?,
            authority: state.object_policies.anchor_authority(tenant)?,
            epoch: state.object_policies.decision_epoch(tenant)?,
        })
    }
    pub(super) fn verify_policy(
        &self,
        policy: &ObjectPolicyLease,
        resources: &SecurityAnchorResources<'_>,
    ) -> Result<()> {
        policy.verify_owner(resources.instance, resources.governor.retained_memory())?;
        policy.verify_captured_state(self.mark, self.security)
    }
    pub(super) fn anchor_state(&self, authority: [u8; 32]) -> Result<AnchorState> {
        if self.authority != Some(authority) {
            return Err(activation::staged());
        }
        let mark = self.mark.ok_or_else(activation::staged)?;
        let security = self.security.ok_or_else(activation::staged)?;
        Ok(AnchorState {
            policy_generation: mark.generation,
            policy_digest: mark.digest,
            security: security.chain_state(),
        })
    }
}
impl CapturedSecurityHead {
    /// Called only during a host's native state guard. Capturing a Local pin
    /// clones immutable file/delta views and performs no payload/KMS I/O.
    pub(in crate::engine) fn capture(
        state: &State,
        storage: &LocalStorage,
        tenant: &str,
        frame: MemoryReservation,
    ) -> Result<Self> {
        Ok(Self {
            native: NativeSecurityHead::from_state(state, tenant)?,
            snapshot: authority::AuthorityRepository::capture_authority(
                storage,
                state.commit_seq,
                state.commit_seq,
            )?,
            _frame: frame,
        })
    }
    pub(super) fn policy(
        &self,
        host: &impl SecurityAnchorHost,
        principal: &ObjectPolicyPrincipal,
        deadline: Deadline,
        work: Option<&mut ResourceBudget>,
    ) -> Result<ObjectPolicyLease> {
        let resources = host.anchor_resources();
        let policy = source::load_captured_object_policy(
            self.snapshot.as_ref(),
            resources.instance.clone(),
            resources.governor.retained_memory(),
            &principal.tenant,
            deadline,
            work,
            self.native.mark,
            self.native.security,
        )?
        .ok_or(Error::Forbidden)?;
        policy.authorize_management(principal, deadline)?;
        self.native.verify_policy(&policy, &resources)?;
        verify_policy(host, &policy, deadline)?;
        Ok(policy)
    }
}

pub(super) struct AuthorizedAnchorCapture {
    pub policy: ObjectPolicyLease,
    pub target: AnchorState,
    pub snapshot: Box<dyn authority::AuthorityReadSnapshot>,
    _frame: MemoryReservation,
}
pub(super) fn capture_authorized(
    host: &impl SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    authority: [u8; 32],
    work: &mut ResourceBudget,
) -> Result<AuthorizedAnchorCapture> {
    work.check_deadline().map_err(succession::work_error)?;
    let captured = host.capture_anchor(&principal.tenant, work.deadline())?;
    // All host guards have ended before a decoder, KMS or provider may run.
    let policy = captured.policy(host, principal, work.deadline(), Some(work))?;
    let target = captured.native.anchor_state(authority)?;
    if native_anchor(host, &principal.tenant, authority, work.deadline())? != target {
        return Err(activation::staged());
    }
    Ok(AuthorizedAnchorCapture {
        policy,
        target,
        snapshot: captured.snapshot,
        _frame: captured._frame,
    })
}
pub(super) fn verify_policy(
    host: &impl SecurityAnchorHost,
    policy: &ObjectPolicyLease,
    deadline: Deadline,
) -> Result<ObjectSecurityState> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let resources = host.anchor_resources();
    policy.verify_owner(resources.instance, resources.governor.retained_memory())?;
    host.anchor_head(policy.tenant(), deadline)?
        .verify_policy(policy, &resources)?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(policy.security_receipt())
}
pub(super) fn native_anchor(
    host: &impl SecurityAnchorHost,
    tenant: &str,
    authority: [u8; 32],
    deadline: Deadline,
) -> Result<AnchorState> {
    host.anchor_head(tenant, deadline)?.anchor_state(authority)
}

impl SecurityAnchorHost for Database {
    fn anchor_resources(&self) -> SecurityAnchorResources<'_> {
        SecurityAnchorResources {
            instance: &self.instance,
            governor: &self.resource_governor,
            config: &self.config,
            runtime: &self.device_io_runtime,
        }
    }
    fn anchor_writable(&self) -> Result<()> {
        self.ensure_writable()
    }
    fn anchor_head(&self, tenant: &str, deadline: Deadline) -> Result<NativeSecurityHead> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !self.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "native security source unavailable".into(),
            });
        }
        let state = self.object_policy_state()?;
        NativeSecurityHead::from_state(&state, tenant)
    }
    fn capture_anchor(&self, tenant: &str, deadline: Deadline) -> Result<CapturedSecurityHead> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let frame = self
            .resource_governor
            .retained_memory()
            .reserve(CAPTURE_BYTES)
            .map_err(crate::wal::map_error)?;
        if !self.is_ready() {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "native security source unavailable".into(),
            });
        }
        let state = self.object_policy_state()?;
        CapturedSecurityHead::capture(&state, &self.storage, tenant, frame)
    }
    fn anchor_published(&self) {
        self.activation_published_test_hook();
    }
    fn anchor_query_metadata(&self, bytes: usize) -> Result<MemoryReservation> {
        self.retain_query_security_metadata(bytes)
    }
    fn anchor_health_observed(&self) {
        #[cfg(test)]
        readiness::check_hook(self);
    }
}
