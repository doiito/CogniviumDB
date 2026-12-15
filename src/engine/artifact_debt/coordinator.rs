//! Fixed-upper continuations survive maintenance ticks; no unbounded retry map.
use super::*;
use page::{Identity, Page};

#[derive(Debug)]
struct ScopedSweep {
    sweep: IndexSweep,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub(in crate::engine) struct Coordinator {
    index: IndexSweep,
    retention: RetentionSweep,
    scoped: Option<ScopedSweep>,
    retention_first: bool,
}

impl Coordinator {
    pub fn new() -> Self {
        Self {
            index: IndexSweep {
                filter: IndexReclamationFilter {
                    index_id: None,
                    reclaimed_through: CommitSeq(0),
                    excluded_commit: None,
                },
                cursor: None,
            },
            retention: RetentionSweep {
                filter: RetentionReclamationFilter {
                    reclaimed_through: CommitSeq(0),
                    excluded_commit: None,
                },
                cursor: None,
            },
            scoped: None,
            retention_first: false,
        }
    }

    pub fn global(
        &mut self,
        view: &CatalogView,
        store: &LocalArtifactStore,
        mode: indexes::IndexStartupMode,
        work: &mut ResourceBudget,
    ) -> cognivium_common::Result<WindowReport> {
        work.check_deadline()?;
        if self.index.cursor.is_none() {
            self.index.filter.reclaimed_through = view.head;
        }
        if self.retention.cursor.is_none() {
            self.retention.filter.reclaimed_through = view.head;
        }
        let maximum = MAX_CATALOG_SCAN_EXAMINED / 2;
        let memory = store.load_memory_budget();
        let (index, index_progress) =
            page::index_page(&view.index, &self.index, maximum, memory, work)?;
        let (retention, retention_progress) =
            page::retention_page(&view.retention, &self.retention, maximum, memory, work)?;
        let examined = index_progress.examined + retention_progress.examined;
        let matched = index_progress.matched + retention_progress.matched;
        let scan_complete =
            index_progress.continuation().is_none() && retention_progress.continuation().is_none();
        let order = self.retention_first;
        self.retention_first = !order;
        let (physical, advance) = consume(store, mode, &index, &retention, order, work)?;
        if advance {
            self.index.cursor = index_progress.into_continuation();
            self.retention.cursor = retention_progress.into_continuation();
        }
        Ok(WindowReport {
            physical,
            examined,
            matched,
            scan_complete: advance && scan_complete,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn scoped(
        &mut self,
        view: &CatalogView,
        store: &LocalArtifactStore,
        id: &IndexId,
        excluded: Option<CommitSeq>,
        mode: indexes::IndexStartupMode,
        work: &mut ResourceBudget,
    ) -> cognivium_common::Result<WindowReport> {
        work.check_deadline()?;
        if self.scoped.as_ref().is_none_or(|slot| {
            slot.sweep.filter.index_id.as_ref() != Some(id)
                || slot.sweep.filter.excluded_commit != excluded
        }) {
            let memory = store
                .load_memory_budget()
                .reserve(id.as_str().len() + std::mem::size_of::<ScopedSweep>() + 128)?;
            self.scoped = Some(ScopedSweep {
                sweep: IndexSweep {
                    filter: IndexReclamationFilter {
                        index_id: Some(id.clone()),
                        reclaimed_through: view.head,
                        excluded_commit: excluded,
                    },
                    cursor: None,
                },
                _memory: memory,
            });
        }
        let sweep = &mut self.scoped.as_mut().expect("admitted scoped owner").sweep;
        if sweep.cursor.is_none() {
            sweep.filter.reclaimed_through = view.head;
        }
        let (page, progress) = page::index_page(
            &view.index,
            sweep,
            MAX_CATALOG_SCAN_EXAMINED,
            store.load_memory_budget(),
            work,
        )?;
        let examined = progress.examined;
        let matched = progress.matched;
        let scan_complete = progress.continuation().is_none();
        let (physical, advance) = consume(store, mode, &page, &Page::default(), false, work)?;
        if advance {
            sweep.cursor = progress.into_continuation();
        }
        if advance && scan_complete {
            self.scoped = None;
        }
        Ok(WindowReport {
            physical,
            examined,
            matched,
            scan_complete: advance && scan_complete,
        })
    }

    pub fn startup(
        &mut self,
        view: &CatalogView,
        store: &LocalArtifactStore,
        mode: indexes::IndexStartupMode,
        deadline: Deadline,
    ) -> cognivium_common::Result<ArtifactReconcileReport> {
        if mode == indexes::IndexStartupMode::WritableRecovery {
            let mut work = work_budget(MAX_CATALOG_SCAN_EXAMINED, deadline)?;
            return Ok(self.global(view, store, mode, &mut work)?.physical);
        }
        // Immutable Catalog owners cannot grow. Count all examined entries,
        // not just debt; every presence attempt uses the SAME startup account.
        let total = view
            .index
            .generation_count()?
            .checked_add(
                usize::try_from(view.retention.summary()?.total)
                    .map_err(|_| StableError::new("ARTIFACT_LIMIT", "retention count overflows"))?,
            )
            .ok_or_else(|| StableError::new("ARTIFACT_LIMIT", "startup count overflows"))?;
        let candidates = total
            .checked_mul(2)
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| StableError::new("ARTIFACT_LIMIT", "startup work overflows"))?;
        let mut work = ResourceBudget::new(candidates, 0, deadline);
        self.index.filter.reclaimed_through = view.head;
        self.retention.filter.reclaimed_through = view.head;
        loop {
            let (page, progress) = page::index_page(
                &view.index,
                &self.index,
                MAX_CATALOG_SCAN_EXAMINED,
                store.load_memory_budget(),
                &mut work,
            )?;
            consume(store, mode, &page, &Page::default(), false, &mut work)?;
            self.index.cursor = progress.into_continuation();
            if self.index.cursor.is_none() {
                break;
            }
        }
        loop {
            let (page, progress) = page::retention_page(
                &view.retention,
                &self.retention,
                MAX_CATALOG_SCAN_EXAMINED,
                store.load_memory_budget(),
                &mut work,
            )?;
            consume(store, mode, &Page::default(), &page, false, &mut work)?;
            self.retention.cursor = progress.into_continuation();
            if self.retention.cursor.is_none() {
                break;
            }
        }
        Ok(ArtifactReconcileReport::default())
    }
}

fn consume(
    store: &dyn ArtifactStore,
    mode: indexes::IndexStartupMode,
    index: &Page,
    retention: &Page,
    retention_first: bool,
    work: &mut ResourceBudget,
) -> cognivium_common::Result<(ArtifactReconcileReport, bool)> {
    let count = index.items.len() + retention.items.len();
    let mut report = ArtifactReconcileReport::default();
    if count == 0 {
        return Ok((report, true));
    }
    let (first, second) = if retention_first {
        (&retention.items, &index.items)
    } else {
        (&index.items, &retention.items)
    };
    if mode == indexes::IndexStartupMode::ImmutableReplica {
        for identity in first.iter().chain(second.iter()) {
            if store.contains_with_budget(&identity.key, work)? {
                return Err(StableError::new(
                    if identity.key.index_id.as_str()
                        == retention_runtime::RETENTION_ARTIFACT_INDEX_ID
                    {
                        "RETENTION_RECLAIMED_ARTIFACT_PRESENT"
                    } else {
                        "INDEX_RECLAIMED_ARTIFACT_PRESENT"
                    },
                    "immutable replica contains a catalog-reclaimed artifact",
                ));
            }
        }
        return Ok((report, true));
    }
    let mut session = match store.begin_reclamation_recovery(work) {
        Ok(session) => session,
        Err(_) => {
            report.physical_pending = count as u64;
            return Ok((report, false));
        }
    };
    for Identity { key, digest, .. } in first.iter().chain(second.iter()) {
        match session.reconcile(key, digest, "catalog reclaimed") {
            Ok(ArtifactReclamationOutcome::Quarantined(receipt)) => {
                report.quarantined = report.quarantined.saturating_add(1);
                report.quarantined_bytes =
                    report.quarantined_bytes.saturating_add(receipt.moved_bytes);
            }
            Ok(ArtifactReclamationOutcome::AbsentAfterBarrier) => {}
            Err(_) => report.physical_pending = report.physical_pending.saturating_add(1),
        }
    }
    Ok((report, true))
}
