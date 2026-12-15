//! Immediate host health observation, never a data authorization capability.
use super::*;
use cognivium_policy_floor::directory::DirectorySecurityAnchors;

impl Database {
    /// Checks the actual native head against the configured independent cache.
    /// Performs no file/network I/O or policy decoding. Success is an observation
    /// for this call only; never cache it or substitute it for data authorization.
    pub fn check_current_object_security_anchor(
        &self,
        tenant: &str,
        authority: &ObjectSecurityAnchorAuthority,
        source: &DirectorySecurityAnchors,
        deadline: Deadline,
    ) -> Result<()> {
        check_anchor_host(self, tenant, authority, source, deadline)
    }
}

pub(in crate::engine) fn check_anchor_host(
    database: &impl host::SecurityAnchorHost,
    tenant: &str,
    authority: &ObjectSecurityAnchorAuthority,
    source: &DirectorySecurityAnchors,
    deadline: Deadline,
) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    if !validation::valid_identity(tenant) {
        return Err(Error::InvalidInput("anchor tenant is invalid".into()));
    }
    let deadline = database
        .anchor_resources()
        .governor
        .device_io()
        .try_operation_deadline(deadline)
        .map_err(health_scope_error)?;
    activation::verify_source(database, authority, source)?;
    let digest = anchor::authority_digest(&authority.name);
    let expected = host::native_anchor(database, tenant, digest, deadline)?;
    let absolute = Instant::now() + deadline.remaining();
    let observed = source
        .cached_anchor_state(tenant, absolute)
        .map_err(active::floor_error)?;
    if observed.state != expected {
        return Err(activation::staged());
    }
    database.anchor_health_observed();
    observed
        .verify_current(source, tenant, absolute)
        .map_err(active::floor_error)?;
    if host::native_anchor(database, tenant, digest, deadline)? != expected {
        return Err(activation::staged());
    }
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

fn health_scope_error(error: cognivium_common::StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" | "IO_OPERATION_DEADLINE" => Error::DeadlineExceeded,
        "IO_OPERATION_BUSY" => Error::Backpressure {
            code: "OBJECT_SECURITY_HEALTH_BUSY".into(),
            message: "object-security health account is busy".into(),
        },
        _ => Error::Backpressure {
            code: "OBJECT_SECURITY_HEALTH_SCOPE".into(),
            message: "object-security health scope is unavailable".into(),
        },
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[test]
    fn health_scope_error_separates_transient_busy_from_terminal_scope() {
        let busy = health_scope_error(cognivium_common::StableError::new(
            "IO_OPERATION_BUSY",
            "not exposed",
        ));
        assert!(
            matches!(busy, Error::Backpressure { code, .. } if code == "OBJECT_SECURITY_HEALTH_BUSY")
        );

        for code in [
            "IO_OPERATION_SEALED",
            "IO_OPERATION_STATE",
            "IO_OPERATION_DOMAIN",
        ] {
            let terminal =
                health_scope_error(cognivium_common::StableError::new(code, "not exposed"));
            assert!(
                matches!(terminal, Error::Backpressure { code, .. } if code == "OBJECT_SECURITY_HEALTH_SCOPE")
            );
        }

        assert!(matches!(
            health_scope_error(cognivium_common::StableError::new(
                "IO_OPERATION_DEADLINE",
                "not exposed",
            )),
            Error::DeadlineExceeded
        ));
    }
}

#[cfg(test)]
type CheckHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! { static CHECK: std::cell::RefCell<Option<CheckHook>> = std::cell::RefCell::new(None); }
#[cfg(test)]
pub(super) fn set_check_hook(hook: CheckHook) {
    CHECK.with(|slot| *slot.borrow_mut() = Some(hook));
}
#[cfg(test)]
pub(super) fn check_hook(db: &Database) {
    let hook = CHECK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
