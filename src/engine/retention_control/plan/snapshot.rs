//! Capture head/revision together; detect mutation before grace classification.
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_retention_catalog::{RetentionCatalog, RetentionCatalogPage};
use std::sync::Arc;

pub(super) struct CapturedCatalog {
    pub(super) catalog: Arc<RetentionCatalog>,
    pub(super) head: u64,
    revision: u64,
}
impl CapturedCatalog {
    pub(super) fn take(db: &Database) -> Result<Self> {
        let state = db.state.try_read().map_err(inspection::state_error)?;
        let catalog = &state.catalog.retention_catalog;
        let revision = catalog.read_status().map_err(read_error)?.summary.revision;
        Ok(Self {
            catalog: catalog.clone(),
            head: state.commit_seq,
            revision,
        })
    }
    pub(super) fn page(
        &self,
        request: RetentionCatalogPageRequest<'_>,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<RetentionCatalogPage> {
        let page = self
            .catalog
            .page(request, memory, work)
            .map_err(read_error)?;
        if page.revision() != self.revision {
            return Err(cursor::conflict());
        }
        Ok(page)
    }
}
