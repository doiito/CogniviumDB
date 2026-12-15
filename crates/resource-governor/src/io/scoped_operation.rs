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
    /// Retain the original account and earliest endpoint without allocating an
    /// observer or renewing any allowance. None adds no request deadline.
    pub fn capture_write_operation_with_deadline(
        &self,
        requested: Option<Deadline>,
    ) -> Result<Self> {
        let mut bound = self.capture_write_operation()?;
        bound.2 = bound.2.into_iter().chain(requested).min();
        bound.check_operation_available()?;
        Ok(bound)
    }

    /// Run synchronous work under the same write account and an optional
    /// earlier endpoint. Existing component handles debit this exact account.
    /// Nested same-account scopes restore their parent on every exit path.
    pub fn run_with_write_deadline<T>(
        &self,
        requested: Option<Deadline>,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let bound = self.capture_write_operation_with_deadline(requested)?;
        run_bound(bound, operation)
    }

    /// Restore a captured read or write account on this thread, preserving its
    /// permissions and earliest endpoint. None adds no deadline. No observer,
    /// scheduling domain or allowance is created, including for nested work.
    pub fn run_with_inherited_deadline<T>(
        &self,
        requested: Option<Deadline>,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let mut bound = match self.capture_required_operation() {
            Ok(bound) => bound,
            Err(error) if error.code == "IO_OPERATION_REQUIRED" => {
                self.capture_write_operation()?
            }
            Err(error) => return Err(error),
        };
        bound.2 = bound.2.into_iter().chain(requested).min();
        bound.check_operation_available()?;
        run_bound(bound, operation)
    }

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

fn run_bound<T>(bound: DeviceIoGovernor, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    if bound.1.is_none() && bound.2.is_none() {
        return operation();
    }
    let guard = CURRENT.with(|current| {
        let mut current = current.try_borrow_mut().map_err(|_| scope_error())?;
        let parent = current.replace(bound.clone());
        Ok(RestoreScope {
            parent,
            _thread: PhantomData,
        })
    })?;
    let result = operation();
    drop(guard);
    let value = result?;
    bound.check_operation_available()?;
    Ok(value)
}

impl DeviceIoScopedOperation {
    pub fn receipt(&self) -> Result<DeviceIoOperationReceipt> {
        self.observer.receipt()
    }

    pub fn seal(&self) -> Result<DeviceIoOperationReceipt> {
        self.observer.seal()
    }

    pub fn run<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.bound.check_operation_available()?;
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
        self.bound.check_operation_available()?;
        self.observer.check_available()?;
        Ok(value)
    }
}

struct ScopeGuard(PhantomData<Rc<()>>);

struct RestoreScope {
    parent: Option<DeviceIoGovernor>,
    _thread: PhantomData<Rc<()>>,
}

impl Drop for RestoreScope {
    fn drop(&mut self) {
        CURRENT.with(|current| {
            *current.borrow_mut() = self.parent.take();
        });
    }
}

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
        let selected = bound.1.as_ref();
        if governor.1.as_ref().is_some_and(|explicit| {
            selected.is_none_or(|selected| !explicit.shares_account(selected))
        }) {
            return Err(StableError::new(
                "IO_OPERATION_CONFLICT",
                "explicit and scoped I/O accounts disagree",
            ));
        }
        Ok(selected.cloned())
    })
}

pub(super) fn deadline(governor: &DeviceIoGovernor) -> Result<Option<Deadline>> {
    // Preserve the same domain/conflict checks even for an unobserved deadline
    // scope. Resolving the endpoint never creates or changes an account.
    resolve(governor)?;
    CURRENT.with(|current| {
        let current = current.try_borrow().map_err(|_| scope_error())?;
        Ok(governor
            .2
            .into_iter()
            .chain(current.as_ref().and_then(|bound| bound.2))
            .min())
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
mod deadline_tests;
#[cfg(test)]
mod inherited_tests;
#[cfg(test)]
mod tests;
