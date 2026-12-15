//! Logical verification at the same durable S as the original physical cap.
use super::*;
use crate::{read_view::PointReadCounters, snapshot::LocalSnapshot};
use cognivium_storage_api::SnapshotReader;
use cognivium_storage_delta::DeltaSnapshot;

impl AuthenticatedEncryptedStorageBackupSnapshot {
    /// Borrow a semantic reader of the captured physical prefix. The mutable
    /// H-S suffix is absent. No live Storage lock, current path or new writer
    /// participates; the original view and historical-key owners remain held.
    /// Reads use the same captured cumulative account on the executing thread.
    pub fn with_durable_snapshot<T>(
        &self,
        deadline: Option<Deadline>,
        run: impl FnOnce(&dyn SnapshotReader) -> Result<T>,
    ) -> Result<T> {
        let source = &self.source;
        source
            .resources
            .governor
            .run_with_inherited_deadline(deadline, || {
                // Reserve before the one temporary counters allocation. Locals
                // drop the complete reader before refunding its original sponsor.
                let bytes = size_of::<LocalSnapshot>()
                    + size_of::<PointReadCounters>()
                    + 2 * size_of::<usize>()
                    + 64;
                let _memory = source.resources.memory.reserve(bytes)?;
                let snapshot = LocalSnapshot {
                    seq: source.durable_head,
                    files: source.view.clone(),
                    delta: DeltaSnapshot::empty_with_memory(source.resources.memory.clone()),
                    point: Arc::new(PointReadCounters::default()),
                    max_point_batch_rows: source.resources.config.max_point_batch_rows,
                    max_point_batch_materialized_bytes: source
                        .resources
                        .config
                        .max_point_batch_materialized_bytes,
                    max_range_page_rows: source.resources.config.max_range_page_rows,
                    max_range_page_materialized_bytes: source
                        .resources
                        .config
                        .max_range_page_materialized_bytes,
                };
                run(&snapshot)
            })
    }
}
