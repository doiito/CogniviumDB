//! Trusted host orchestration, separate from request authentication and data access.
use super::*;
use cognivium_common::{MemoryReservation, Retained};
use cognivium_policy_floor::{
    PolicyFloor,
    directory::{AnchorPublication, DirectorySecurityAnchors},
};
mod binding;
mod config;
mod health;
mod host_adapter;
use host_adapter::SecurityControlHost;
mod encrypted;
pub use encrypted::EncryptedObjectSecurityAnchorControl;
mod io;
mod lifecycle;
mod neutral;
pub(in crate::engine) use neutral::PreparedNeutralExtension;
mod operations;
mod query;
pub(in crate::engine) use encrypted::prepare_control_for_encrypted;
pub(in crate::engine) use query::ControlQueryBinding;
#[cfg(test)]
mod tests;

pub struct ObjectSecurityAnchorControl {
    config: config::Document,
    digest: [u8; 32],
    authority: ObjectSecurityAnchorAuthority,
    binding: RwLock<Option<binding::Binding>>,
    neutral_proofs: RwLock<Vec<neutral::NeutralProofSlot>>,
    neutral_updates: Vec<AtomicBool>,
    lifecycle: AtomicU64,
    _owner: MemoryReservation,
}
/// Explicit local operator options; never decoded from a request body.
pub struct ObjectPolicyFilePublishOptions<'a> {
    pub expected_generation: Option<u64>,
    pub idempotency_key: &'a str,
    pub bootstrap: bool,
}
impl std::fmt::Debug for ObjectPolicyFilePublishOptions<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectPolicyFilePublishOptions")
            .field("bootstrap", &self.bootstrap)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for ObjectSecurityAnchorControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityAnchorControl")
            .field("tenants", &self.config.tenants.len())
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Default, Serialize)]
pub struct ObjectSecurityAnchorControlReport {
    pub tenants: usize,
    pub current: usize,
    pub activation_attempts: usize,
    pub failed: usize,
    pub cancelled: bool,
}
impl Database {
    #[cfg(test)]
    pub(crate) fn test_object_security_resources(
        &self,
    ) -> Result<cognivium_resource_governor::ResourceGovernorSnapshot> {
        self.resource_governor.snapshot().map_err(resource_error)
    }

    /// Only trusted host configuration may choose this file. The immutable
    /// configuration owns its original process memory until this monitor drops.
    pub fn prepare_object_security_anchor_control(
        &self,
        path: &Path,
        work: &mut ResourceBudget,
    ) -> Result<Arc<ObjectSecurityAnchorControl>> {
        prepare_control(self, path, work)
    }
}
pub(in crate::engine) fn prepare_control(
    db: &impl host::SecurityAnchorHost,
    path: &Path,
    work: &mut ResourceBudget,
) -> Result<Arc<ObjectSecurityAnchorControl>> {
    let owner = db
        .anchor_resources()
        .governor
        .retained_memory()
        .reserve(config::CONFIG_OWNER_BYTES)
        .map_err(resource_error)?;
    let bytes = io::read(db, path, config::MAXIMUM_CONFIG_BYTES, work)?;
    let (config, digest) = config::Document::decode(&bytes, db)?;
    work.check_deadline().map_err(succession::work_error)?;
    let authority = ObjectSecurityAnchorAuthority::trusted_host(&config.authority)?;
    let neutral_proofs = (0..config.tenants.len())
        .map(|_| neutral::NeutralProofSlot::default())
        .collect();
    let neutral_updates = (0..config.tenants.len())
        .map(|_| AtomicBool::new(false))
        .collect();
    let control = Arc::new(ObjectSecurityAnchorControl {
        config,
        digest,
        authority,
        binding: RwLock::new(None),
        neutral_proofs: RwLock::new(neutral_proofs),
        neutral_updates,
        lifecycle: AtomicU64::new(1),
        _owner: owner,
    });
    control.validate_root_for_host(db, &db.anchor_resources().config.data_dir, work)?;
    Ok(control)
}

impl ObjectSecurityAnchorControl {
    #[cfg(test)]
    pub(crate) fn test_neutral_proof_counts(&self, tenant: &str) -> (usize, usize) {
        let index = self.config.index(tenant).unwrap();
        let slots = self.neutral_proofs.read().unwrap();
        (
            usize::from(slots[index].current.is_some()),
            usize::from(slots[index].pending.is_some()),
        )
    }

    #[cfg(test)]
    pub(crate) fn test_install_source(
        &self,
        db: &Database,
        source: Arc<DirectorySecurityAnchors>,
    ) -> Result<()> {
        self.install_source(db, source).map(|_| ())
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_install_source_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        source: Arc<DirectorySecurityAnchors>,
    ) -> Result<()> {
        self.install_source(db, source).map(|_| ())
    }

    pub fn startup_budget() -> ResourceBudget {
        ResourceBudget::new(
            config::DEFAULT_CANDIDATES,
            config::DEFAULT_IO_BYTES,
            Deadline::after(Duration::from_millis(config::DEFAULT_TIMEOUT_MS)),
        )
    }
    pub fn operation_budget(&self) -> ResourceBudget {
        self.config.work()
    }
    pub fn refresh_interval(&self) -> Duration {
        Duration::from_millis(self.config.refresh_interval_ms)
    }
    pub fn invalidate(&self) {
        let _ = self.set_available(false);
    }
    /// Host supplies the entire managed root, not just the current generation.
    pub fn validate_lifecycle_root(
        &self,
        db: &Database,
        root: &Path,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        self.validate_root_for_host(db, root, work)
    }
    fn validate_root_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        root: &Path,
        work: &mut ResourceBudget,
    ) -> Result<()> {
        let resources = db.anchor_resources();
        let absolute = if root.is_absolute() {
            root.to_path_buf()
        } else {
            std::env::current_dir()?.join(root)
        };
        if absolute.as_os_str().len() > 4096 {
            return Err(config::invalid_config());
        }
        work.consume_candidates(64)
            .map_err(succession::work_error)?;
        let device = resources.runtime.resolve_operation_device(
            &absolute,
            &resources.governor.config().io,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 64,
            },
            work.deadline(),
        )?;
        work.consume_candidates(1).map_err(succession::work_error)?;
        let root = cognivium_resource_governor::stream_io::metadata_operation_until(
            device.governor(),
            cognivium_resource_governor::IoContext::maintenance(),
            work.deadline(),
            || std::fs::canonicalize(&absolute),
        )
        .map_err(io::scope_error)?;
        if self.config.source.starts_with(&root) || root.starts_with(&self.config.source) {
            return Err(config::invalid_config());
        }
        work.check_deadline().map_err(succession::work_error)
    }
    #[cfg(test)]
    pub(crate) fn current_source(&self) -> Result<Arc<DirectorySecurityAnchors>> {
        self.binding
            .try_read()
            .map_err(|_| unavailable())?
            .as_ref()
            .map(|binding| binding.source.clone())
            .ok_or_else(unavailable)
    }
    pub fn check_tenant(&self, db: &Database, tenant: &str, deadline: Deadline) -> Result<()> {
        self.check_tenant_for_host(db, tenant, deadline)
    }
    fn check_tenant_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<()> {
        let epoch = self.lifecycle_epoch()?;
        self.config.entry(tenant)?;
        let binding = self.current_binding()?;
        self.check_binding(db, tenant, &binding, deadline)?;
        if self.lifecycle_epoch()? != epoch || !binding.same(&self.current_binding()?) {
            return Err(unavailable());
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    /// Data-readiness check; a cached canonical neutral-prefix proof may cover
    /// an independently sourced head behind the native full security chain.
    pub fn check_data_tenant(&self, db: &Database, tenant: &str, deadline: Deadline) -> Result<()> {
        self.check_data_tenant_for_host(db, tenant, deadline)
    }
    fn check_data_tenant_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<()> {
        let epoch = self.lifecycle_epoch()?;
        self.config.index(tenant)?;
        let binding = self.current_binding()?;
        self.data_proof(db, tenant, &binding, deadline)?;
        if self.lifecycle_epoch()? != epoch || !binding.same(&self.current_binding()?) {
            return Err(unavailable());
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    pub fn check_all(&self, db: &Database, deadline: Deadline) -> Result<()> {
        self.check_all_for_host(db, deadline)
    }
    /// Global data readiness observes every configured tenant under one
    /// original endpoint and binding. An admitted neutral proof is an
    /// observation only; strict operator checks and data grants are separate.
    pub(crate) fn check_all_data_tenants(&self, db: &Database, deadline: Deadline) -> Result<()> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.check_all_readiness(db, deadline, true)
    }
    fn check_all_for_host(
        &self,
        db: &impl host::SecurityAnchorHost,
        deadline: Deadline,
    ) -> Result<()> {
        self.check_all_readiness(db, deadline, false)
    }
    fn check_all_readiness(
        &self,
        db: &impl host::SecurityAnchorHost,
        deadline: Deadline,
        allow_neutral_prefix: bool,
    ) -> Result<()> {
        let epoch = self.lifecycle_epoch()?;
        let binding = self.current_binding()?;
        for entry in &self.config.tenants {
            if allow_neutral_prefix {
                let _ = self.data_proof(db, &entry.tenant, &binding, deadline)?;
            } else {
                self.check_binding(db, &entry.tenant, &binding, deadline)?;
            }
        }
        if self.lifecycle_epoch()? != epoch || !binding.same(&self.current_binding()?) {
            return Err(unavailable());
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)
    }
    fn source(
        &self,
        db: &impl host::SecurityAnchorHost,
        cancel: &AtomicBool,
        work: &mut ResourceBudget,
    ) -> Result<binding::Binding> {
        if cancel.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let previous = self.binding.try_read().map_err(|_| unavailable())?.clone();
        if let Some(binding) = &previous
            && Arc::ptr_eq(&binding.instance, db.anchor_resources().instance)
            && binding
                .source
                .shares_memory_account(db.anchor_resources().governor.retained_memory())
        {
            return Ok(binding.clone());
        }
        let source = activation::open_anchor_source(
            db,
            &self.config.source,
            &self.authority,
            Duration::from_secs(30),
            work,
            false,
        )?;
        if cancel.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        self.install_source(db, source)
    }
}
fn same_head(a: &AnchorPublication, b: &AnchorPublication) -> bool {
    a.revision == b.revision && a.digest == b.digest && a.state == b.state
}
fn unavailable() -> Error {
    Error::Backpressure {
        code: "OBJECT_SECURITY_CONTROL_UNAVAILABLE".into(),
        message: "security anchor control unavailable".into(),
    }
}
