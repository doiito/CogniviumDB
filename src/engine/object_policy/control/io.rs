use super::*;
use cognivium_private_file::PrivateFileIo;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io};
use std::{
    error::Error as StdError,
    fs::File,
    io::{self, Read},
};

struct ConfigIo<'a> {
    governor: &'a DeviceIoGovernor,
    work: &'a mut ResourceBudget,
    #[cfg(unix)]
    device: u64,
}
impl PrivateFileIo for ConfigIo<'_> {
    fn metadata<T>(&mut self, operation: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        self.work.consume_candidates(1).map_err(io::Error::other)?;
        stream_io::metadata_operation_until(
            self.governor,
            IoContext::maintenance(),
            self.work.deadline(),
            operation,
        )
        .map_err(io::Error::other)
    }
    fn read_file(&mut self, file: &File, capacity: usize, limit: u64) -> io::Result<Vec<u8>> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if self.metadata(|| file.metadata())?.dev() != self.device {
                return Err(io::Error::other(
                    "private configuration file device differs from its resolved parent",
                ));
            }
        }
        self.work.consume_io(limit).map_err(io::Error::other)?;
        let mut bytes = Vec::with_capacity(capacity);
        stream_io::GovernedReader::with_deadline(
            file,
            self.governor.clone(),
            IoContext::maintenance(),
            self.work.deadline(),
        )
        .take(limit)
        .read_to_end(&mut bytes)?;
        self.work.check_deadline().map_err(io::Error::other)?;
        Ok(bytes)
    }
}
pub(super) fn read(
    db: &impl host::SecurityAnchorHost,
    path: &Path,
    maximum: usize,
    work: &mut ResourceBudget,
) -> Result<Vec<u8>> {
    if !path.is_absolute() || path.to_str().is_none() || path.as_os_str().len() > 4096 {
        return Err(config::invalid_config());
    }
    work.consume_candidates(64)
        .map_err(succession::work_error)?;
    let device = db.anchor_resources().runtime.resolve_operation_device(
        path.parent().ok_or_else(config::invalid_config)?,
        &db.anchor_resources().governor.config().io,
        cognivium_resource_governor::DeviceIoOperationLimits {
            maximum_admitted_data_bytes: maximum as u64 + 1,
            maximum_metadata_operations: 64,
        },
        work.deadline(),
    )?;
    let governor = device.governor();
    work.tighten_deadline(
        governor
            .operation_deadline(work.deadline())
            .map_err(scope_error)?,
    );
    work.consume_candidates(1).map_err(succession::work_error)?;
    let parent = stream_io::metadata_operation_until(
        governor,
        IoContext::maintenance(),
        work.deadline(),
        || std::fs::symlink_metadata(path.parent().expect("validated parent")),
    )
    .map_err(scope_error)?;
    let mut io = ConfigIo {
        governor,
        work,
        #[cfg(unix)]
        device: {
            use std::os::unix::fs::MetadataExt;
            parent.dev()
        },
    };
    let result = cognivium_private_file::read_private_bytes_with_io(
        path,
        "security anchor host configuration",
        maximum as u64,
        &mut io,
    );
    match result {
        Ok(snapshot) => Ok(snapshot.bytes),
        Err(error) => {
            let mut current: Option<&dyn StdError> = Some(&error);
            while let Some(source) = current {
                if let Some(stable) = source.downcast_ref::<cognivium_common::StableError>() {
                    return Err(scope_error(stable.clone()));
                }
                current = source.source();
            }
            Err(config::invalid_config())
        }
    }
}
pub(super) fn scope_error(error: cognivium_common::StableError) -> Error {
    if matches!(
        error.code.as_str(),
        "DEADLINE_EXCEEDED" | "IO_OPERATION_DEADLINE"
    ) {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: "OBJECT_SECURITY_CONTROL_BUDGET".into(),
            message: "security control work or I/O scope unavailable".into(),
        }
    }
}
