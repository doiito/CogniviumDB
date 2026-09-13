use crate::{ReclaimReport, RecoveryPackConfig, files, format};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::path::Path;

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
    reconcile_inner(directory, active_file_name, config, governor, context, None)
}

pub fn reconcile_with_governor_and_counters(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &crate::RecoveryPackNamespaceCounters,
) -> Result<ReclaimReport> {
    reconcile_inner(
        directory,
        active_file_name,
        config,
        governor,
        context,
        Some(counters),
    )
}

fn reconcile_inner(
    directory: &Path,
    active_file_name: Option<&str>,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: Option<&crate::RecoveryPackNamespaceCounters>,
) -> Result<ReclaimReport> {
    config.validate()?;
    if let Some(active) = active_file_name
        && files::parse_pack_name(active).is_none()
    {
        return Err(format::corrupt("invalid active recovery pack name"));
    }
    if !crate::namespace::path_exists(directory, governor, context, counters)? {
        return Ok(ReclaimReport::default());
    }
    crate::namespace::ensure_directory(directory, governor, context, counters)?;
    let mut report = crate::namespace::reconcile(
        directory,
        active_file_name,
        config,
        governor,
        context,
        counters,
    )?;
    if report.deleted_files > 0
        && files::sync_directory(directory, governor, context, counters).is_err()
    {
        report.directory_sync_pending = true;
        report.last_error_code = Some("RECOVERY_PACK_RECLAIM_SYNC".into());
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish;
    use std::fs;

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
