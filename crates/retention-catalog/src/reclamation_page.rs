//! Same bounded scan contract for Retired and Failed reclaimed origins.
use super::*;
use cognivium_common::{
    ResourceBudget, SharedMemoryBudget,
    catalog_scan::{self, CatalogScanCursor, CatalogScanProgress, CatalogScanRequest},
};
use std::ops::Bound::{Excluded, Included, Unbounded};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionReclamationFilter {
    pub reclaimed_through: CommitSeq,
    pub excluded_commit: Option<CommitSeq>,
}

pub type RetentionReclamationCursor =
    CatalogScanCursor<Generation, RetentionReclamationFilter, cognivium_common::Retained<()>>;
pub type RetentionReclamationProgress =
    CatalogScanProgress<Generation, RetentionReclamationFilter, cognivium_common::Retained<()>>;

#[derive(Debug)]
pub struct RetentionReclamationPageRequest<'a> {
    pub after: Option<&'a RetentionReclamationCursor>,
    pub filter: &'a RetentionReclamationFilter,
    pub maximum_examined: usize,
}

impl RetentionCatalog {
    /// Borrowed under a finite try-read guard. No physical I/O/reentry or
    /// retained authority reference is allowed in the visitor.
    /// An encrypted member refuses before its logical-only callback. Earlier
    /// callbacks in the bounded window are not rolled back on visitor error.
    pub fn visit_reclamation_page(
        &self,
        request: RetentionReclamationPageRequest<'_>,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
        mut visitor: impl FnMut(Generation, &Digest) -> Result<()>,
    ) -> Result<RetentionReclamationProgress> {
        let scan = CatalogScanRequest {
            identity: &self.identity,
            after: request.after,
            context: request.filter,
            maximum_examined: request.maximum_examined,
            maximum_key_heap_bytes: 0,
            context_heap_bytes: 0,
        };
        scan.validate(work)?;
        let state = self.try_read()?;
        let lower = request
            .after
            .map_or(Unbounded, |cursor| Excluded(*cursor.after()));
        let upper = request
            .after
            .map_or(Unbounded, |cursor| Included(*cursor.upper()));
        catalog_scan::visit_window(
            scan,
            state.entries.range((lower, upper)),
            memory,
            work,
            |_| 0,
            |generation, record| {
                if record.state != RetentionLifecycleState::Reclaimed {
                    return Ok(false);
                }
                let reclaimed = record.reclaimed_at.ok_or_else(|| {
                    StableError::new(
                        "INVALID_RETENTION_GENERATION",
                        "reclaimed generation has no durable commit",
                    )
                })?;
                if reclaimed > request.filter.reclaimed_through
                    || request.filter.excluded_commit == Some(reclaimed)
                {
                    return Ok(false);
                }
                let Some(artifact) = &record.artifact else {
                    return Ok(false);
                };
                artifact.require_plaintext()?;
                visitor(*generation, &artifact.manifest_digest)?;
                Ok(true)
            },
        )
    }
}
