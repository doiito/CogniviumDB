use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

use cogniviumdb::api::{
    Action, ApiKeys, AuthenticatedResourceWrite, ReloadableAuthorizer, RequestSecurityContext,
    SharedAuthorizer, authorize_data_query,
};
use cogniviumdb::{
    Database, Deadline, Error, ObjectSecurityAnchorControl, SecurityQueryContext,
    SecurityQueryOptions,
};
use serde::Serialize;

use crate::failure::Failure;

pub(crate) struct FfiSecurity {
    control: Arc<ObjectSecurityAnchorControl>,
    identity: Arc<ReloadableAuthorizer>,
    cancelled: AtomicBool,
    closed: AtomicBool,
    refresh_gate: Mutex<()>,
}

impl std::fmt::Debug for FfiSecurity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FfiSecurity")
            .field("closed", &self.closed.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct SecurityRefreshReport {
    tenants: usize,
    current: usize,
    activation_attempts: usize,
    failed: usize,
    cancelled: bool,
    refresh_interval_ms: u64,
}

impl FfiSecurity {
    pub(crate) fn authorize_query(
        &self,
        database: &Database,
        credential: &[u8],
        purpose: Option<&str>,
        workspace: Option<&str>,
        deadline: Deadline,
    ) -> Result<SecurityQueryContext, Failure> {
        if self.closed.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let context = RequestSecurityContext::for_action(Action::QueryExecute, purpose, workspace)
            .map_err(|_| Failure::invalid("INVALID_CONTEXT", "query context is invalid"))?;
        let authorizer: SharedAuthorizer = self.identity.clone();
        let principal = authorize_data_query(database, authorizer, credential, context, deadline)
            .map_err(Failure::from)?;
        database
            .security_query_context_with_control(
                principal,
                self.control.clone(),
                SecurityQueryOptions::bounded(deadline),
            )
            .map_err(Failure::from)
    }

    pub(crate) fn prepare(
        database: &Database,
        keys: &ApiKeys,
        control_file: &Path,
    ) -> Result<Self, Failure> {
        let identity = Arc::new(ReloadableAuthorizer::new(keys.authorizer())?);
        let control = database.prepare_object_security_anchor_control(
            control_file,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )?;
        let security = Self {
            control,
            identity,
            cancelled: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            refresh_gate: Mutex::new(()),
        };
        security.refresh(database)?;
        Ok(security)
    }

    pub(crate) fn authorize_resource_write(
        &self,
        database: &Database,
        tenant: &str,
        credential: &[u8],
        purpose: Option<&str>,
        workspace: Option<&str>,
    ) -> Result<AuthenticatedResourceWrite, Failure> {
        if self.closed.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let authorizer: SharedAuthorizer = self.identity.clone();
        AuthenticatedResourceWrite::authorize(
            database,
            authorizer,
            self.control.clone(),
            tenant,
            credential,
            purpose,
            workspace,
        )
        .map_err(Failure::from)
    }

    pub(crate) fn refresh(&self, database: &Database) -> Result<SecurityRefreshReport, Failure> {
        let _refresh = match self.refresh_gate.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                return Err(Failure::from(Error::Backpressure {
                    code: "OBJECT_SECURITY_REFRESH_BUSY".to_owned(),
                    message: "security anchor refresh is already running".to_owned(),
                }));
            }
            Err(TryLockError::Poisoned(_)) => {
                self.control.invalidate();
                return Err(Failure::internal("FFI security refresh gate is poisoned"));
            }
        };
        if self.closed.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire) {
            self.control.invalidate();
            return Err(unavailable());
        }
        let report = match self.control.refresh(database, &self.cancelled) {
            Ok(report) => report,
            Err(error) => {
                self.control.invalidate();
                return Err(Failure::from(error));
            }
        };
        if report.cancelled || report.failed != 0 {
            self.control.invalidate();
            return Err(Failure::from(Error::Backpressure {
                code: "OBJECT_SECURITY_ACTIVATION_STAGED".to_owned(),
                message: "security anchor activation is not current".to_owned(),
            }));
        }
        let refresh_interval_ms = u64::try_from(self.control.refresh_interval().as_millis())
            .map_err(|_| Failure::internal("security refresh interval overflowed"))?;
        Ok(SecurityRefreshReport {
            tenants: report.tenants,
            current: report.current,
            activation_attempts: report.activation_attempts,
            failed: report.failed,
            cancelled: report.cancelled,
            refresh_interval_ms,
        })
    }

    pub(crate) fn shutdown(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancelled.store(true, Ordering::Release);
        self.identity.mark_unavailable();
        self.control.invalidate();
        let guard = self
            .refresh_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.control.invalidate();
        drop(guard);
    }
}

fn unavailable() -> Failure {
    Failure::from(Error::Backpressure {
        code: "OBJECT_SECURITY_CONTROL_UNAVAILABLE".to_owned(),
        message: "security anchor control unavailable".to_owned(),
    })
}

impl Drop for FfiSecurity {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.identity.mark_unavailable();
        self.control.invalidate();
    }
}
