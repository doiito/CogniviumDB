use super::*;
use crate::engine::object_policy::host::{self as native, SecurityAnchorHost};
use cognivium_policy_floor::directory::{AnchorState, DirectoryAnchorConfig};

pub(in crate::engine) fn open_anchor_source(
    host: &impl SecurityAnchorHost,
    path: &Path,
    authority: &ObjectSecurityAnchorAuthority,
    freshness: Duration,
    work: &mut ResourceBudget,
    initialize: bool,
) -> Result<Arc<DirectorySecurityAnchors>> {
    work.check_deadline().map_err(succession::work_error)?;
    work.consume_candidates(64)
        .map_err(succession::work_error)?;
    let resources = host.anchor_resources();
    let device = resources.runtime.resolve_operation_device(
        path,
        &resources.governor.config().io,
        cognivium_resource_governor::DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 4096,
            maximum_metadata_operations: 64,
        },
        work.deadline(),
    )?;
    let database_root = if resources.config.data_dir.is_absolute() {
        resources.config.data_dir.clone()
    } else {
        std::env::current_dir()?.join(&resources.config.data_dir)
    };
    let config = DirectoryAnchorConfig::trusted_host(
        path.to_owned(),
        database_root,
        authority.name.clone(),
        freshness,
        resources.config.backup_capacity_emergency_reserve_bytes,
    );
    let memory = resources.governor.retained_memory().clone();
    let source = if initialize {
        DirectorySecurityAnchors::initialize(config, memory, device.governor().clone(), work)
    } else {
        DirectorySecurityAnchors::open(config, memory, device.governor().clone(), work)
    }
    .map_err(source_error)?;
    work.check_deadline().map_err(succession::work_error)?;
    Ok(Arc::new(source))
}

pub(in crate::engine) fn bootstrap_anchor(
    host: &impl SecurityAnchorHost,
    bootstrap: &ObjectSecurityAnchorBootstrapAuthority,
    principal: &ObjectPolicyPrincipal,
    authority: &ObjectSecurityAnchorAuthority,
    source: Arc<DirectorySecurityAnchors>,
    work: &mut ResourceBudget,
    deadline_ms: u64,
) -> Result<ActiveObjectSecurityLease> {
    bootstrap.verify(host)?;
    host.anchor_writable()?;
    work.tighten_deadline(deadline(deadline_ms)?);
    verify_source(host, authority, &source)?;
    if principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    let authority = anchor::authority_digest(&authority.name);
    let captured = native::capture_authorized(host, principal, authority, work).map_err(
        |error| match error {
            Error::CodedConflict { code, .. } if code == "OBJECT_SECURITY_ANCHOR_STAGED" => {
                rejected("registered native authority differs")
            }
            error => error,
        },
    )?;
    let current = captured.target;
    let seed = source
        .pending_bootstrap_seed(&principal.tenant, work)
        .map_err(source_error)?
        .unwrap_or(current);
    source
        .bootstrap_tenant(&principal.tenant, seed, work)
        .map_err(source_error)?;
    host.anchor_published();
    if native::verify_policy(host, &captured.policy, work.deadline())
        .map_err(after_publication_error)?
        .chain_state()
        != current.security
        || seed != current
    {
        return Err(staged());
    }
    if native::native_anchor(host, &principal.tenant, authority, work.deadline())? != current {
        return Err(staged());
    }
    active::bind_security_host(host, principal, captured.policy, source, work.deadline())
}

pub(in crate::engine) fn activate_anchor(
    host: &impl SecurityAnchorHost,
    principal: &ObjectPolicyPrincipal,
    authority: &ObjectSecurityAnchorAuthority,
    source: Arc<DirectorySecurityAnchors>,
    work: &mut ResourceBudget,
    deadline_ms: u64,
) -> Result<ActiveObjectSecurityLease> {
    host.anchor_writable()?;
    verify_source(host, authority, &source)?;
    if principal.workspace.is_some() {
        return Err(Error::Forbidden);
    }
    let prepared = succession::prepare_for_host(
        host,
        principal,
        authority,
        source.clone(),
        work,
        deadline_ms,
    )?;
    let target = AnchorState {
        policy_generation: prepared.policy_generation(),
        policy_digest: prepared.policy_digest(),
        security: prepared.proof_for_host(host)?.target(),
    };
    source
        .compare_and_publish(
            &principal.tenant,
            target,
            prepared.proof_for_host(host)?,
            work,
        )
        .map_err(source_error)?;
    host.anchor_published();
    prepared
        .verify_native_host(host)
        .map_err(after_publication_error)?;
    work.check_deadline().map_err(succession::work_error)?;
    active::bind_security_host(
        host,
        principal,
        prepared.into_policy(),
        source,
        work.deadline(),
    )
}
