use crate::{SegmentedWal, WalReclaimReport};
use cognivium_common::Result;
use cognivium_resource_governor::IoContext;

impl SegmentedWal {
    /// Reclaim only segment IDs absent from the installed Manifest. The Engine
    /// must validate every retention-anchor dependency before invoking this.
    pub fn reconcile_unreferenced_segments(&self) -> Result<WalReclaimReport> {
        self.require_writable()?;
        self.health.ensure_healthy()?;
        let context = IoContext::maintenance();
        let mut report = crate::namespace::reconcile(
            &self.directory,
            &self.manifest,
            &self.config,
            &self.device_io,
            context,
            &self.namespace,
        )?;
        if (report.deleted_segments > 0 || report.deleted_temporaries > 0)
            && crate::namespace::sync_directory(
                &self.directory,
                &self.device_io,
                context,
                &self.namespace,
            )
            .is_err()
        {
            report.directory_sync_pending = true;
            report.last_error_code = Some("WAL_RECLAIM_SYNC".into());
        }
        Ok(report)
    }
}
