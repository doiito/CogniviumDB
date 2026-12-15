use std::{io, time::Duration};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoPermit, IoRequest,
    stream_io::{
        GovernedReader, GovernedWriter, metadata_operation, metadata_operation_until,
        metadata_result_operation, metadata_result_operation_until,
    },
};

use crate::{RecoveryPackCapacityCounters, RecoveryPackNamespaceCounters};

/// Explicit resources shared by recovery-pack readers and writers.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryPackResources<'a> {
    pub(crate) device_io: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) page_codecs: &'a PageCodecRuntime,
    pub(crate) capacity_counters: Option<&'a RecoveryPackCapacityCounters>,
    pub(crate) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
    deadline: Option<Deadline>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RecoveryPackIo<'a> {
    pub(crate) device_io: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
    pub(crate) deadline: Option<Deadline>,
}

impl<'a> RecoveryPackResources<'a> {
    pub const fn new(
        device_io: &'a DeviceIoGovernor,
        context: IoContext,
        page_codecs: &'a PageCodecRuntime,
    ) -> Self {
        Self {
            device_io,
            context,
            page_codecs,
            capacity_counters: None,
            namespace_counters: None,
            deadline: None,
        }
    }

    pub const fn with_capacity_counters(
        mut self,
        counters: &'a RecoveryPackCapacityCounters,
    ) -> Self {
        self.capacity_counters = Some(counters);
        self
    }

    pub const fn with_namespace_counters(
        mut self,
        counters: &'a RecoveryPackNamespaceCounters,
    ) -> Self {
        self.namespace_counters = Some(counters);
        self
    }

    /// Applies one unchanged absolute deadline to every governed I/O
    /// admission performed by this reader/writer operation.
    pub const fn with_deadline(mut self, deadline: Deadline) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Check the existing explicit/account/scope endpoint before a coordinator
    /// admits its own metadata. This creates no observer, clock or allowance.
    pub fn check_deadline(self) -> Result<()> {
        self.io().check_deadline()
    }

    pub(crate) const fn io(self) -> RecoveryPackIo<'a> {
        RecoveryPackIo {
            device_io: self.device_io,
            context: self.context,
            namespace_counters: self.namespace_counters,
            deadline: self.deadline,
        }
    }
}

impl<'a> RecoveryPackIo<'a> {
    pub(crate) const fn unbounded(
        device_io: &'a DeviceIoGovernor,
        context: IoContext,
        namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
    ) -> Self {
        Self {
            device_io,
            context,
            namespace_counters,
            deadline: None,
        }
    }

    pub(crate) const fn until(
        device_io: &'a DeviceIoGovernor,
        context: IoContext,
        namespace_counters: Option<&'a RecoveryPackNamespaceCounters>,
        deadline: Deadline,
    ) -> Self {
        Self {
            device_io,
            context,
            namespace_counters,
            deadline: Some(deadline),
        }
    }

    pub(crate) fn check_deadline(self) -> Result<()> {
        if self
            .deadline
            .is_some_and(|deadline| deadline.check().is_err())
        {
            return Err(deadline_exceeded());
        }
        // Intersect the existing operation/scope endpoint without creating an
        // observer, refilling allowances or assigning a finite endpoint to None.
        // This also rejects an expired original account before memory admission.
        self.device_io
            .operation_deadline(self.deadline.unwrap_or_else(Deadline::unbounded))
            .map(|_| ())
    }

    pub(crate) fn metadata<T>(self, operation: impl FnOnce() -> io::Result<T>) -> Result<T> {
        match self.deadline {
            Some(deadline) => {
                metadata_operation_until(self.device_io, self.context, deadline, operation)
            }
            None => metadata_operation(self.device_io, self.context, operation),
        }
    }

    pub(crate) fn metadata_result<T>(self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        match self.deadline {
            Some(deadline) => {
                metadata_result_operation_until(self.device_io, self.context, deadline, operation)
            }
            None => metadata_result_operation(self.device_io, self.context, operation),
        }
    }

    pub(crate) fn acquire(self, request: IoRequest) -> Result<IoPermit> {
        match self.deadline {
            Some(deadline) => self.device_io.acquire(
                request,
                deadline.min(Deadline::after(Duration::from_millis(
                    self.device_io.config().default_wait_millis,
                ))),
            ),
            None => self.device_io.acquire_default(request),
        }
    }

    pub(crate) fn reader<R>(self, inner: R) -> GovernedReader<R> {
        match self.deadline {
            Some(deadline) => {
                GovernedReader::with_deadline(inner, self.device_io.clone(), self.context, deadline)
            }
            None => GovernedReader::new(inner, self.device_io.clone(), self.context),
        }
    }

    pub(crate) fn writer<W>(self, inner: W) -> GovernedWriter<W> {
        match self.deadline {
            Some(deadline) => {
                GovernedWriter::with_deadline(inner, self.device_io.clone(), self.context, deadline)
            }
            None => GovernedWriter::new(inner, self.device_io.clone(), self.context),
        }
    }
}

fn deadline_exceeded() -> StableError {
    StableError {
        code: "IO_ADMISSION_TIMEOUT".into(),
        message: "recovery pack operation deadline exceeded".into(),
        retryable: true,
    }
}
