use super::runtime_error;
use crate::{Error, Result};
use cognivium_resource_governor::DeviceIoScopedOperation;

/// Preserve the original Engine error even if the observer's exit deadline
/// check fails too. A post-success expiry remains an uncertain client result.
pub(in crate::engine) fn run_operation<T>(
    io: &DeviceIoScopedOperation,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let mut result = None;
    let observed = io.run(|| {
        result = Some(operation());
        Ok(())
    });
    match result {
        Some(Err(error)) => Err(error),
        Some(Ok(value)) => {
            observed.map_err(runtime_error)?;
            Ok(value)
        }
        None => {
            observed.map_err(runtime_error)?;
            Err(Error::Conflict(
                "retention I/O scope did not execute".into(),
            ))
        }
    }
}
