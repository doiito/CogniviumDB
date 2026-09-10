use crate::{SegmentedWal, WalReclaimReport, files};
use cognivium_common::Result;
use cognivium_resource_governor::{IoContext, stream_io::metadata_operation};
use std::{collections::BTreeSet, fs};

impl SegmentedWal {
    /// Reclaim only segment IDs absent from the installed Manifest. The Engine
    /// must validate every retention-anchor dependency before invoking this.
    pub fn reconcile_unreferenced_segments(&self) -> Result<WalReclaimReport> {
        self.health.ensure_healthy()?;
        let context = IoContext::maintenance();
        let inventory = files::Inventory::read(&self.directory, &self.config)?;
        let active = self
            .manifest
            .sealed
            .iter()
            .map(|segment| segment.id)
            .chain(std::iter::once(self.manifest.current_segment_id))
            .collect::<BTreeSet<_>>();
        let mut report = WalReclaimReport::default();
        for id in inventory.segments.difference(&active) {
            let path = files::segment_path(&self.directory, *id);
            let bytes = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_file() => metadata.len(),
                _ => {
                    record_pending(&mut report, "WAL_RECLAIM_IDENTITY");
                    continue;
                }
            };
            match metadata_operation(&self.device_io, context, || fs::remove_file(path)) {
                Ok(()) => {
                    report.deleted_segments = report.deleted_segments.saturating_add(1);
                    report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
                }
                Err(_) => record_pending(&mut report, "WAL_RECLAIM_IO"),
            }
        }
        if report.deleted_segments > 0
            && files::sync_directory(&self.directory, &self.device_io, context).is_err()
        {
            report.directory_sync_pending = true;
            report.last_error_code = Some("WAL_RECLAIM_SYNC".into());
        }
        Ok(report)
    }
}

fn record_pending(report: &mut WalReclaimReport, code: &str) {
    report.pending_segments = report.pending_segments.saturating_add(1);
    report.last_error_code = Some(code.into());
}
