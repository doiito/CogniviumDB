use std::{cell::Cell, fmt::Debug, fs::Metadata, path::Path};

use cognivium_common::Deadline;
use cognivium_resource_governor::{
    DeviceIdentity, DeviceIoGovernor, IoClass, IoOutcome, IoRequest, WorkloadId,
};
use serde::Serialize;

use crate::error::{Error, Result};

pub const DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION: u16 = 1;
const RESOLUTION_WORKLOAD: WorkloadId = WorkloadId(0x434f_474e_4956_4955);

pub trait DeviceIdentityResolver: Debug + Send + Sync {
    /// Resolves one existing, real directory through the supplied metadata
    /// capability. Implementations used for certified operations must not
    /// perform external metadata I/O outside this context.
    fn identify_directory(
        &self,
        path: &Path,
        context: &DeviceIdentityResolutionContext<'_>,
    ) -> Result<DeviceIdentity>;
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct DeviceIdentityResolutionReceipt {
    pub format_version: u16,
    pub metadata_operations: u64,
    pub failed_operations: u64,
    pub complete: bool,
}

impl DeviceIdentityResolutionReceipt {
    pub fn validate(self) -> Result<Self> {
        if self.format_version != DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION
            || self.failed_operations != 0
            || !self.complete
        {
            return Err(Error::InvalidInput(
                "device identity resolution receipt is incomplete or invalid".into(),
            ));
        }
        Ok(self)
    }
}

enum ResolutionMode<'a> {
    Bootstrap {
        maximum_metadata_operations: u64,
        metadata_operations: Cell<u64>,
        failed_operations: Cell<u64>,
    },
    Governed(&'a DeviceIoGovernor),
}

/// The only supported external metadata-I/O path for a device resolver.
/// Bootstrap contexts enforce a local cumulative limit; governed contexts
/// acquire a metadata permit from the operation-bound device handle.
pub struct DeviceIdentityResolutionContext<'a> {
    mode: ResolutionMode<'a>,
    deadline: Deadline,
}

impl Debug for DeviceIdentityResolutionContext<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeviceIdentityResolutionContext")
            .field("mode", &self.mode_name())
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl<'a> DeviceIdentityResolutionContext<'a> {
    pub(super) fn bootstrap(maximum_metadata_operations: u64, deadline: Deadline) -> Result<Self> {
        if maximum_metadata_operations == 0 {
            return Err(limit_error());
        }
        deadline.check().map_err(stable_error)?;
        Ok(Self {
            mode: ResolutionMode::Bootstrap {
                maximum_metadata_operations,
                metadata_operations: Cell::new(0),
                failed_operations: Cell::new(0),
            },
            deadline,
        })
    }

    pub(super) fn governed(governor: &'a DeviceIoGovernor, deadline: Deadline) -> Self {
        Self {
            mode: ResolutionMode::Governed(governor),
            deadline,
        }
    }

    /// Admits exactly one metadata operation before invoking it and settles
    /// the appropriate ledger after it returns.
    pub fn metadata_operation<T>(
        &self,
        operation: impl FnOnce() -> std::io::Result<T>,
    ) -> Result<T> {
        self.deadline.check().map_err(stable_error)?;
        match &self.mode {
            ResolutionMode::Bootstrap {
                maximum_metadata_operations,
                metadata_operations,
                failed_operations,
            } => {
                let next = metadata_operations
                    .get()
                    .checked_add(1)
                    .filter(|value| value <= maximum_metadata_operations)
                    .ok_or_else(limit_error)?;
                metadata_operations.set(next);
                match operation() {
                    Ok(value) => Ok(value),
                    Err(error) => {
                        failed_operations.set(failed_operations.get().saturating_add(1));
                        Err(error.into())
                    }
                }
            }
            ResolutionMode::Governed(governor) => {
                let permit = governor
                    .acquire(
                        IoRequest::metadata(IoClass::Maintenance, RESOLUTION_WORKLOAD),
                        self.deadline,
                    )
                    .map_err(stable_error)?;
                match operation() {
                    Ok(value) => {
                        permit.finish(0, IoOutcome::Success).map_err(stable_error)?;
                        Ok(value)
                    }
                    Err(error) => {
                        permit.finish(0, IoOutcome::Failed).map_err(stable_error)?;
                        Err(error.into())
                    }
                }
            }
        }
    }

    pub(super) fn finish_bootstrap(&self) -> Result<DeviceIdentityResolutionReceipt> {
        let ResolutionMode::Bootstrap {
            metadata_operations,
            failed_operations,
            ..
        } = &self.mode
        else {
            return Err(Error::InvalidInput(
                "governed device resolution has no bootstrap receipt".into(),
            ));
        };
        let metadata_operations = metadata_operations.get();
        let failed_operations = failed_operations.get();
        if failed_operations != 0 {
            return Err(Error::InvalidInput(
                "device resolver did not complete its bounded metadata proof".into(),
            ));
        }
        DeviceIdentityResolutionReceipt {
            format_version: DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION,
            metadata_operations,
            failed_operations,
            complete: true,
        }
        .validate()
    }

    fn mode_name(&self) -> &'static str {
        match self.mode {
            ResolutionMode::Bootstrap { .. } => "bootstrap",
            ResolutionMode::Governed(_) => "governed",
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FilesystemDeviceIdentityResolver;

impl DeviceIdentityResolver for FilesystemDeviceIdentityResolver {
    fn identify_directory(
        &self,
        path: &Path,
        context: &DeviceIdentityResolutionContext<'_>,
    ) -> Result<DeviceIdentity> {
        let metadata = context.metadata_operation(|| std::fs::symlink_metadata(path))?;
        require_real_directory(path, &metadata)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            DeviceIdentity::parse(format!("unix-dev:{}", metadata.dev())).map_err(stable_error)
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            Err(Error::InvalidInput(
                "default device identity resolution is unsupported on this platform".into(),
            ))
        }
    }
}

fn require_real_directory(path: &Path, metadata: &Metadata) -> Result<()> {
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(Error::InvalidInput(format!(
            "device identity path must be a real directory: {}",
            path.display()
        )));
    }
    Ok(())
}

fn limit_error() -> Error {
    Error::Backpressure {
        code: "DEVICE_IDENTITY_RESOLUTION_LIMIT".into(),
        message: "device identity metadata admission exceeds its hard limit".into(),
    }
}

fn stable_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("{}: {}", error.code, error.message))
    }
}
