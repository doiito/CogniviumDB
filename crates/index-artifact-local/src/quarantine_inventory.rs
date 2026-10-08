//! Bounded flat-generation byte inventory; no payload reads or recursive tree.
use cognivium_common::{Deadline, Result};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{MAX_ARTIFACT_FILES, io, io_error};

#[cfg(test)]
mod tests;

pub(crate) fn bytes(
    device_io: &DeviceIoGovernor,
    root: &std::path::Path,
    context: IoContext,
    deadline: Deadline,
) -> Result<u64> {
    let mut reader = io::metadata_with_deadline(device_io, context, Some(deadline), || {
        std::fs::read_dir(root)
    })?;
    let mut entries = 0_usize;
    let mut total = 0_u64;
    loop {
        let (count, bytes, finished, certifiable) =
            io::metadata_result_with_deadline(device_io, context, Some(deadline), || {
                let mut count = 0;
                let mut bytes = 0_u64;
                for _ in 0..64 {
                    let Some(entry) = reader.next().transpose().map_err(io_error)? else {
                        return Ok((count, bytes, true, true));
                    };
                    if entries + count > MAX_ARTIFACT_FILES {
                        return Ok((count, 0, true, false));
                    }
                    let metadata = std::fs::symlink_metadata(entry.path()).map_err(io_error)?;
                    if !metadata.is_file() || metadata.file_type().is_symlink() {
                        // Unknown nested/corrupt topology is not certified as
                        // zero size; the receipt deliberately makes no byte claim.
                        return Ok((count, 0, true, false));
                    }
                    count += 1;
                    let Some(next) = bytes.checked_add(metadata.len()) else {
                        return Ok((count, 0, true, false));
                    };
                    bytes = next;
                }
                Ok((count, bytes, false, true))
            })?;
        if !certifiable {
            return Ok(0);
        }
        entries += count;
        let Some(next) = total.checked_add(bytes) else {
            return Ok(0);
        };
        total = next;
        if finished {
            return Ok(total);
        }
    }
}
