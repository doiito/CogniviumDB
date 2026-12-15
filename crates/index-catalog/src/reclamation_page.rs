//! Borrow only durable terminal identities, including empty-but-advancing pages.
use super::*;
use cognivium_common::{
    ResourceBudget, SharedMemoryBudget,
    catalog_scan::{self, CatalogScanCursor, CatalogScanProgress, CatalogScanRequest},
};
use std::{
    mem::size_of,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::TryLockError,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexReclamationFilter {
    pub index_id: Option<IndexId>,
    pub reclaimed_through: CommitSeq,
    pub excluded_commit: Option<CommitSeq>,
}

pub type IndexReclamationCursor = CatalogScanCursor<(IndexId, Generation), IndexReclamationFilter>;

#[derive(Debug)]
pub struct IndexReclamationPageRequest<'a> {
    pub after: Option<&'a IndexReclamationCursor>,
    pub filter: &'a IndexReclamationFilter,
    pub maximum_examined: usize,
}

impl IndexCatalog {
    /// Fixed-size count for an immutable startup work plan; no record clones.
    pub fn generation_count(&self) -> Result<usize> {
        Ok(self.read()?.entries.len())
    }

    /// No filesystem work or Catalog reentry is allowed in the visitor. Its
    /// borrowed digest is not a lease. Failed pages return no new cursor.
    pub fn visit_reclamation_page(
        &self,
        request: IndexReclamationPageRequest<'_>,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
        mut visitor: impl FnMut(&IndexId, Generation, &Digest) -> Result<()>,
    ) -> Result<CatalogScanProgress<(IndexId, Generation), IndexReclamationFilter>> {
        self.visit_reclamation_artifact_page(request, memory, work, |id, generation, artifact| {
            visitor(id, generation, &artifact.manifest_digest)
        })
    }

    /// Borrows the complete durable artifact binding for encrypted lifecycle
    /// consumers. The callback runs under the same read lock as the legacy
    /// logical-digest visitor and must not perform filesystem I/O or re-enter
    /// a Catalog mutation path.
    pub fn visit_reclamation_artifact_page(
        &self,
        request: IndexReclamationPageRequest<'_>,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
        mut visitor: impl FnMut(&IndexId, Generation, &GenerationArtifact) -> Result<()>,
    ) -> Result<CatalogScanProgress<(IndexId, Generation), IndexReclamationFilter>> {
        let context_bytes = request
            .filter
            .index_id
            .as_ref()
            .map_or(0, |id| id.as_str().len());
        if context_bytes > 4096 {
            return Err(StableError::new(
                "CATALOG_SCAN_KEY",
                "filter identity exceeds limit",
            ));
        }
        let scan = CatalogScanRequest {
            identity: &self.identity,
            after: request.after,
            context: request.filter,
            maximum_examined: request.maximum_examined,
            maximum_key_heap_bytes: 4096,
            context_heap_bytes: context_bytes,
        };
        scan.validate(work)?;
        let state = self.state.try_read().map_err(|error| match error {
            TryLockError::WouldBlock => StableError {
                code: "INDEX_CATALOG_BUSY".into(),
                message: "index catalog is busy".into(),
                retryable: true,
            },
            TryLockError::Poisoned(_) => {
                StableError::new("LOCK_POISONED", "index catalog lock poisoned")
            }
        })?;
        // Initial per-index bounds need only two small keys, prepaid before
        // cloning. Subsequent windows borrow their charged cursor bounds.
        let _bounds_memory = if request.after.is_none() && request.filter.index_id.is_some() {
            Some(memory.reserve(context_bytes * 2 + 2 * size_of::<(IndexId, Generation)>() + 128)?)
        } else {
            None
        };
        let bounds = if request.after.is_none() {
            request.filter.index_id.as_ref().map(|id| {
                (
                    (id.clone(), Generation(0)),
                    (id.clone(), Generation(u64::MAX)),
                )
            })
        } else {
            None
        };
        let lower = request
            .after
            .map(|cursor| Excluded(cursor.after()))
            .or_else(|| bounds.as_ref().map(|(lower, _)| Included(lower)))
            .unwrap_or(Unbounded);
        let upper = request
            .after
            .map(|cursor| Included(cursor.upper()))
            .or_else(|| bounds.as_ref().map(|(_, upper)| Included(upper)))
            .unwrap_or(Unbounded);
        catalog_scan::visit_window(
            scan,
            state.entries.range((lower, upper)),
            memory,
            work,
            |key| key.0.as_str().len(),
            |(id, generation), record| {
                if record.state != LifecycleState::Reclaimed {
                    return Ok(false);
                }
                let reclaimed = record.reclaimed_at.ok_or_else(|| {
                    StableError::new(
                        "INVALID_GENERATION",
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
                visitor(id, *generation, artifact)?;
                Ok(true)
            },
        )
    }
}

#[cfg(test)]
mod tests;
