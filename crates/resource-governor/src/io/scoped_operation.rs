//! Explicit synchronous I/O accounting for already-open component handles.

use std::{cell::RefCell, marker::PhantomData, rc::Rc};

use super::*;

thread_local! {
    static CURRENT: RefCell<Option<DeviceIoGovernor>> = const { RefCell::new(None) };
}

/// A shared cumulative account, not a new scheduling or capacity domain.
/// Only governed I/O on the thread executing `run` is in scope. Trusted callers
/// must not bypass governed I/O or dispatch work to unscoped background threads.
#[derive(Debug, Clone)]
pub struct DeviceIoScopedOperation {
    bound: DeviceIoGovernor,
    observer: DeviceIoOperationObserver,
}

impl DeviceIoGovernor {
    pub fn observe_scoped_operation(
        &self,
        memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<DeviceIoScopedOperation> {
        let (bound, observer) = self.observe_operation(memory, limits, deadline)?;
        Ok(DeviceIoScopedOperation { bound, observer })
    }

    pub fn observe_scoped_read_operation(
        &self,
        memory: &SharedMemoryBudget,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<DeviceIoScopedOperation> {
        let (bound, observer) = self.observe_read_operation(memory, limits, deadline)?;
        Ok(DeviceIoScopedOperation { bound, observer })
    }
}

impl DeviceIoScopedOperation {
    pub fn receipt(&self) -> Result<DeviceIoOperationReceipt> {
        self.observer.receipt()
    }

    pub fn seal(&self) -> Result<DeviceIoOperationReceipt> {
        self.observer.seal()
    }

    pub fn run<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.observer.check_available()?;
        let guard = CURRENT.with(|current| {
            let mut current = current.try_borrow_mut().map_err(|_| scope_error())?;
            if current.is_some() {
                return Err(scope_error());
            }
            *current = Some(self.bound.clone());
            Ok(ScopeGuard(PhantomData))
        })?;
        let result = operation();
        drop(guard);
        let value = result?;
        self.observer.check_available()?;
        Ok(value)
    }
}

struct ScopeGuard(PhantomData<Rc<()>>);

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        // No user code runs while CURRENT is borrowed; the private guard never
        // escapes run, and nested installation is rejected before mutation.
        CURRENT.with(|current| {
            current.borrow_mut().take();
        });
    }
}

pub(super) fn resolve(governor: &DeviceIoGovernor) -> Result<Option<DeviceIoOperationObserver>> {
    CURRENT.with(|current| {
        let current = current.try_borrow().map_err(|_| scope_error())?;
        let Some(bound) = current.as_ref() else {
            return Ok(governor.1.clone());
        };
        if !governor.shares_domain(bound) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "scoped I/O used an unbound scheduling domain",
            ));
        }
        let selected = bound.1.as_ref().ok_or_else(scope_error)?;
        if governor
            .1
            .as_ref()
            .is_some_and(|explicit| !explicit.shares_account(selected))
        {
            return Err(StableError::new(
                "IO_OPERATION_CONFLICT",
                "explicit and scoped I/O accounts disagree",
            ));
        }
        Ok(Some(selected.clone()))
    })
}

fn scope_error() -> StableError {
    StableError::new(
        "IO_OPERATION_SCOPE",
        "synchronous I/O operation scope is already active or unavailable",
    )
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
