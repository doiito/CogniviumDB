use crate::{ReclaimReport, RecoveryPackConfig, files, format};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::metadata_operation};
use std::{fs, path::Path};

/// Remove only canonical, inactive pack artifacts. The caller must first prove
/// the active descriptor and exclude concurrent pack publication.
pub fn reconcile(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
) -> Result<ReclaimReport> {
    reconcile_with_governor(
        directory,
        active_file_name,
        config,
        &crate::default_governor()?,
        IoContext::maintenance(),
    )
}

pub fn reconcile_with_governor(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<ReclaimReport> {
    config.validate()?;
    if let Some(active) = active_file_name
        && files::parse_pack_name(active).is_none()
    {
        return Err(format::corrupt("invalid active recovery pack name"));
    }
    if !directory.try_exists().map_err(format::io_error)? {
        return Ok(ReclaimReport::default());
    }
    files::ensure_directory(directory)?;
    let mut report = ReclaimReport::default();
    let mut entries = 0_usize;
    for entry in fs::read_dir(directory).map_err(format::io_error)? {
        let entry = entry.map_err(format::io_error)?;
        entries = entries
            .checked_add(1)
            .ok_or_else(|| format::limit("recovery directory entry overflow"))?;
        if entries > config.max_directory_entries {
            return Err(format::limit("recovery directory entry budget exceeded"));
        }
        if !entry.file_type().map_err(format::io_error)?.is_file() {
            return Err(format::corrupt(
                "recovery directory entries must be regular files",
            ));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| format::corrupt("non-UTF-8 recovery filename"))?;
        let managed = files::parse_pack_name(&name).is_some() || files::is_temporary(&name);
        if !managed {
            return Err(format::corrupt("unrecognized recovery directory entry"));
        }
        if active_file_name == Some(name.as_str()) {
            continue;
        }
        let bytes = entry.metadata().map_err(format::io_error)?.len();
        match metadata_operation(governor, context, || fs::remove_file(entry.path()))
            .map_err(format::governed_io_error)
        {
            Ok(()) => {
                report.deleted_files = report.deleted_files.saturating_add(1);
                report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
            }
            Err(_) => record_pending(&mut report, "RECOVERY_PACK_RECLAIM_IO"),
        }
    }
    if report.deleted_files > 0 && files::sync_directory(directory, governor, context).is_err() {
        report.directory_sync_pending = true;
        report.last_error_code = Some("RECOVERY_PACK_RECLAIM_SYNC".into());
    }
    Ok(report)
}

fn record_pending(report: &mut ReclaimReport, code: &str) {
    report.pending_files = report.pending_files.saturating_add(1);
    report.last_error_code = Some(code.into());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish;

    #[test]
    fn reconcile_keeps_only_active_pack_and_removes_crash_temporary() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let first = publish(root.path(), &config, 1, |sink| sink(1, b"one")).unwrap();
        let second = publish(root.path(), &config, 1, |sink| sink(1, b"two")).unwrap();
        let temporary = root.path().join(files::temporary_name(99));
        fs::write(&temporary, b"partial").unwrap();
        let report = reconcile(root.path(), Some(&second.descriptor.file_name), &config).unwrap();
        assert_eq!(report.deleted_files, 2);
        assert_eq!(report.pending_files, 0);
        assert!(!first.path.exists());
        assert!(!temporary.exists());
        assert!(second.path.exists());
        crate::verify(root.path(), &second.descriptor, &config).unwrap();
    }

    #[test]
    fn reconcile_rejects_unknown_or_nonregular_entries_without_deleting_them() {
        let root = tempfile::tempdir().unwrap();
        let config = RecoveryPackConfig::default();
        let unknown = root.path().join("unknown");
        fs::write(&unknown, b"preserve").unwrap();
        assert!(reconcile(root.path(), None, &config).is_err());
        assert_eq!(fs::read(unknown).unwrap(), b"preserve");
    }
}
