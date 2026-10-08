//! Optional absolute request deadline, without a new scope or scheduling domain.
use std::time::Duration;

use cognivium_common::{Deadline, Result, StableError};

use crate::{DeviceIoGovernor, IoPermit, IoRequest};

pub(super) fn acquire(
    governor: &DeviceIoGovernor,
    request: IoRequest,
    deadline: Option<Deadline>,
) -> Result<IoPermit> {
    match deadline {
        None => governor.acquire_default(request),
        Some(deadline) => governor.acquire(
            request,
            deadline.min(Deadline::after(Duration::from_millis(
                governor.config().default_wait_millis,
            ))),
        ),
    }
}

pub(super) fn check(governor: &DeviceIoGovernor, deadline: Option<Deadline>) -> Result<()> {
    if let Some(deadline) = deadline {
        // resolve also rejects foreign domains and conflicting explicit/TLS
        // accounts. Never replace an existing observer with a second scope.
        governor.check_operation_available()?;
        deadline.check().map_err(|_| StableError {
            code: "IO_ADMISSION_TIMEOUT".into(),
            message: "absolute I/O request deadline expired".into(),
            retryable: true,
        })?;
    }
    Ok(())
}
