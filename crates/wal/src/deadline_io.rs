//! One optional absolute endpoint shared by encrypted WAL owner I/O.

use std::io;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{
        GovernedReader, GovernedWriter, metadata_operation, metadata_operation_until,
        metadata_result_operation, metadata_result_operation_until,
    },
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct WalIo<'a> {
    governor: &'a DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
}

impl<'a> WalIo<'a> {
    pub(crate) const fn unbounded(governor: &'a DeviceIoGovernor, context: IoContext) -> Self {
        Self {
            governor,
            context,
            deadline: None,
        }
    }

    pub(crate) const fn until(
        governor: &'a DeviceIoGovernor,
        context: IoContext,
        deadline: Deadline,
    ) -> Self {
        Self {
            governor,
            context,
            deadline: Some(deadline),
        }
    }

    pub(crate) const fn with_optional_deadline(
        governor: &'a DeviceIoGovernor,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Self {
        Self {
            governor,
            context,
            deadline,
        }
    }

    pub(crate) fn check(self) -> Result<()> {
        if self
            .deadline
            .is_some_and(|deadline| deadline.check().is_err())
        {
            return Err(timeout());
        }
        self.governor
            .operation_deadline(self.deadline.unwrap_or_else(Deadline::unbounded))
            .map(|_| ())
            .map_err(|error| {
                if error.code == "DEADLINE_EXCEEDED" {
                    timeout()
                } else {
                    error
                }
            })
    }

    pub(crate) fn metadata<T>(self, operation: impl FnOnce() -> io::Result<T>) -> Result<T> {
        match self.deadline {
            Some(deadline) => {
                metadata_operation_until(self.governor, self.context, deadline, operation)
            }
            None => metadata_operation(self.governor, self.context, operation),
        }
    }

    pub(crate) fn metadata_result<T>(self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        match self.deadline {
            Some(deadline) => {
                metadata_result_operation_until(self.governor, self.context, deadline, operation)
            }
            None => metadata_result_operation(self.governor, self.context, operation),
        }
    }

    pub(crate) fn reader<R>(self, inner: R) -> GovernedReader<R> {
        match self.deadline {
            Some(deadline) => {
                GovernedReader::with_deadline(inner, self.governor.clone(), self.context, deadline)
            }
            None => GovernedReader::new(inner, self.governor.clone(), self.context),
        }
    }

    pub(crate) fn writer<W>(self, inner: W) -> GovernedWriter<W> {
        match self.deadline {
            Some(deadline) => {
                GovernedWriter::with_deadline(inner, self.governor.clone(), self.context, deadline)
            }
            None => GovernedWriter::new(inner, self.governor.clone(), self.context),
        }
    }
}

fn timeout() -> StableError {
    StableError {
        code: "IO_ADMISSION_TIMEOUT".into(),
        message: "encrypted WAL operation deadline exceeded".into(),
        retryable: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use cognivium_resource_governor::{
        DeviceIoOperationLimits, DeviceIoOperationReceipt, IoGovernorConfig,
    };
    use std::time::Duration;

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }
    fn limits() -> DeviceIoOperationLimits {
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 1,
        }
    }

    #[test]
    fn absent_endpoint_check_creates_no_account_and_debits_no_original_io() {
        let gov = governor();
        WalIo::unbounded(&gov, IoContext::maintenance())
            .check()
            .unwrap();
        assert_eq!(
            gov.capture_required_operation().unwrap_err().code,
            "IO_OPERATION_REQUIRED"
        );
        assert_eq!(
            gov.operation_deadline(Deadline::unbounded()).unwrap(),
            Deadline::unbounded()
        );
        let memory = SharedMemoryBudget::new(4096);
        let scope = gov
            .observe_scoped_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        scope
            .run(|| WalIo::unbounded(&gov, IoContext::maintenance()).check())
            .unwrap();
        assert_eq!(
            scope.receipt().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn original_readonly_account_remains_readonly_and_zero_io_after_check() {
        let gov = governor();
        let memory = SharedMemoryBudget::new(4096);
        let scope = gov
            .observe_scoped_read_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        scope
            .run(|| {
                WalIo::unbounded(&gov, IoContext::maintenance()).check()?;
                assert_eq!(
                    gov.capture_required_write_operation().unwrap_err().code,
                    "IO_OPERATION_READ_ONLY"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(
            scope.receipt().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn sealed_original_account_refuses_and_explicit_expiry_keeps_original_priority() {
        let gov = governor();
        let memory = SharedMemoryBudget::new(4096);
        let scope = gov
            .observe_scoped_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        let bound = scope.run(|| gov.capture_required_operation()).unwrap();
        scope.seal().unwrap();
        assert_eq!(
            WalIo::unbounded(&bound, IoContext::maintenance())
                .check()
                .unwrap_err()
                .code,
            "IO_OPERATION_SEALED"
        );
        let error = WalIo::until(
            &bound,
            IoContext::maintenance(),
            Deadline::after(Duration::ZERO),
        )
        .check()
        .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(
            scope.receipt().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        drop(bound);
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn foreign_original_operation_domain_refuses_without_admitting_any_work() {
        let gov = governor();
        let foreign = governor();
        let memory = SharedMemoryBudget::new(4096);
        let scope = gov
            .observe_scoped_operation(&memory, limits(), Deadline::unbounded())
            .unwrap();
        assert_eq!(
            scope
                .run(|| WalIo::unbounded(&foreign, IoContext::maintenance()).check())
                .unwrap_err()
                .code,
            "IO_OPERATION_DOMAIN"
        );
        assert_eq!(
            scope.receipt().unwrap(),
            DeviceIoOperationReceipt::default()
        );
    }

    #[test]
    fn captured_original_unobserved_endpoint_survives_scope_exit_and_thread_transfer() {
        let gov = governor();
        let deadline = Deadline::after(Duration::from_secs(1));
        let bound = gov
            .run_with_write_deadline(Some(deadline), || gov.capture_write_operation())
            .unwrap();
        assert_eq!(
            bound.capture_required_operation().unwrap_err().code,
            "IO_OPERATION_REQUIRED"
        );
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
        let error =
            std::thread::spawn(move || WalIo::unbounded(&bound, IoContext::maintenance()).check())
                .join()
                .unwrap()
                .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
    }
}
