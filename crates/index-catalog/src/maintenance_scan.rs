//! Bounded, borrowed ordering for encrypted generation maintenance.

use std::ops::Bound::{Excluded, Unbounded};

use super::*;

pub const MAX_INDEX_MAINTENANCE_SCAN_CANDIDATES: usize = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexMaintenanceEpoch(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexMaintenancePhase {
    Active,
    Ready,
    Retired,
}

#[derive(Clone, PartialEq, Eq)]
pub struct IndexMaintenancePosition {
    index_id: IndexId,
    generation: Generation,
}

impl std::fmt::Debug for IndexMaintenancePosition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IndexMaintenancePosition")
            .field("identity", &"[REDACTED]")
            .finish()
    }
}

impl IndexMaintenancePosition {
    pub fn index_id(&self) -> &IndexId {
        &self.index_id
    }

    pub const fn generation(&self) -> Generation {
        self.generation
    }
}

pub struct IndexMaintenancePage {
    pub epoch: IndexMaintenanceEpoch,
    pub examined: usize,
    pub position: Option<IndexMaintenancePosition>,
    pub selected: bool,
    pub complete: bool,
}

impl std::fmt::Debug for IndexMaintenancePage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IndexMaintenancePage")
            .field("epoch", &self.epoch)
            .field("examined", &self.examined)
            .field("has_position", &self.position.is_some())
            .field("selected", &self.selected)
            .field("complete", &self.complete)
            .finish()
    }
}

impl IndexCatalog {
    pub fn maintenance_epoch(&self) -> Result<IndexMaintenanceEpoch> {
        Ok(IndexMaintenanceEpoch(self.read()?.maintenance_epoch))
    }

    /// Scans at most `maximum_examined` authority entries after one exact
    /// position and selects at most one generation in the requested phase.
    /// The callback-free result owns only one bounded IndexId.
    pub fn next_maintenance_page(
        &self,
        phase: IndexMaintenancePhase,
        after: Option<&IndexMaintenancePosition>,
        maximum_examined: usize,
    ) -> Result<IndexMaintenancePage> {
        if !(1..=MAX_INDEX_MAINTENANCE_SCAN_CANDIDATES).contains(&maximum_examined) {
            return Err(StableError::new(
                "INDEX_MAINTENANCE_SCAN_LIMIT",
                "index maintenance scan allowance is outside its bounds",
            ));
        }
        let state = self.read()?;
        match phase {
            IndexMaintenancePhase::Active => scan_active(&state, after, maximum_examined),
            IndexMaintenancePhase::Ready | IndexMaintenancePhase::Retired => {
                scan_lifecycle(&state, phase, after, maximum_examined)
            }
        }
    }
}

pub(super) fn next_epoch(state: &State) -> Result<u64> {
    state.maintenance_epoch.checked_add(1).ok_or_else(|| {
        StableError::new(
            "INDEX_MAINTENANCE_EPOCH_EXHAUSTED",
            "index maintenance epoch is exhausted",
        )
    })
}

fn scan_active(
    state: &State,
    after: Option<&IndexMaintenancePosition>,
    _maximum_examined: usize,
) -> Result<IndexMaintenancePage> {
    let lower = after
        .map(|after| Excluded(after.index_id.clone()))
        .unwrap_or(Unbounded);
    let mut entries = state.active.range((lower, Unbounded));
    let Some((index_id, generation)) = entries.next() else {
        return Ok(empty_page(state, true));
    };
    require_active_member(state, index_id, *generation)?;
    Ok(IndexMaintenancePage {
        epoch: IndexMaintenanceEpoch(state.maintenance_epoch),
        examined: 1,
        position: Some(IndexMaintenancePosition {
            index_id: index_id.clone(),
            generation: *generation,
        }),
        selected: true,
        complete: false,
    })
}

fn scan_lifecycle(
    state: &State,
    phase: IndexMaintenancePhase,
    after: Option<&IndexMaintenancePosition>,
    _maximum_examined: usize,
) -> Result<IndexMaintenancePage> {
    let (expected, authority) = match phase {
        IndexMaintenancePhase::Ready => (LifecycleState::Ready, &state.ready),
        IndexMaintenancePhase::Retired => (LifecycleState::Retired, &state.retired),
        IndexMaintenancePhase::Active => unreachable!("active uses its derived map"),
    };
    let lower = after
        .map(|after| Excluded((after.index_id.clone(), after.generation)))
        .unwrap_or(Unbounded);
    let mut entries = authority.range((lower, Unbounded));
    let Some((index_id, generation)) = entries.next() else {
        return Ok(empty_page(state, true));
    };
    let record = state
        .entries
        .get(&(index_id.clone(), *generation))
        .ok_or_else(|| {
            StableError::new(
                "CATALOG_FRONTIER_CORRUPT",
                "maintenance authority references a missing generation",
            )
        })?;
    if record.descriptor.id != *index_id
        || record.descriptor.generation != *generation
        || record.state != expected
    {
        return Err(StableError::new(
            "CATALOG_FRONTIER_CORRUPT",
            "maintenance authority differs from generation lifecycle",
        ));
    }
    Ok(IndexMaintenancePage {
        epoch: IndexMaintenanceEpoch(state.maintenance_epoch),
        examined: 1,
        position: Some(IndexMaintenancePosition {
            index_id: index_id.clone(),
            generation: *generation,
        }),
        selected: true,
        complete: false,
    })
}

fn empty_page(state: &State, complete: bool) -> IndexMaintenancePage {
    IndexMaintenancePage {
        epoch: IndexMaintenanceEpoch(state.maintenance_epoch),
        examined: 0,
        position: None,
        selected: false,
        complete,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish_ready(catalog: &IndexCatalog, id: &str, generation: u64) {
        let mut record = crate::tests::record(generation, 10);
        record.descriptor.id = IndexId::parse(id).unwrap();
        let watermark = IndexWatermark {
            delta_seq: CommitSeq(10),
            ..record.watermark
        };
        catalog.register(record).unwrap();
        catalog
            .mark_ready(
                &IndexId::parse(id).unwrap(),
                Generation(generation),
                watermark,
            )
            .unwrap();
    }

    #[test]
    fn bounded_pages_follow_active_ready_retired_order_without_identity_debug() {
        let catalog = IndexCatalog::default();
        publish_ready(&catalog, "a-index", 1);
        catalog
            .activate(
                &IndexId::parse("a-index").unwrap(),
                Generation(1),
                None,
                CommitSeq(10),
            )
            .unwrap();
        publish_ready(&catalog, "b-index", 1);
        publish_ready(&catalog, "c-index", 1);
        catalog
            .activate(
                &IndexId::parse("c-index").unwrap(),
                Generation(1),
                None,
                CommitSeq(10),
            )
            .unwrap();
        publish_ready(&catalog, "c-index", 2);
        catalog
            .activate(
                &IndexId::parse("c-index").unwrap(),
                Generation(2),
                Some(Generation(1)),
                CommitSeq(10),
            )
            .unwrap();

        let active = catalog
            .next_maintenance_page(IndexMaintenancePhase::Active, None, 1)
            .unwrap();
        assert!(active.selected);
        assert_eq!(
            active.position.as_ref().unwrap().index_id().as_str(),
            "a-index"
        );
        assert!(!format!("{active:?}").contains("a-index"));
        let next_active = catalog
            .next_maintenance_page(IndexMaintenancePhase::Active, active.position.as_ref(), 1)
            .unwrap();
        assert_eq!(
            next_active.position.as_ref().unwrap().index_id().as_str(),
            "c-index"
        );
        assert_eq!(
            next_active.position.as_ref().unwrap().generation(),
            Generation(2)
        );

        let first_ready = catalog
            .next_maintenance_page(IndexMaintenancePhase::Ready, None, 1)
            .unwrap();
        assert!(first_ready.selected);
        assert_eq!(first_ready.examined, 1);
        assert_eq!(
            first_ready.position.as_ref().unwrap().index_id().as_str(),
            "b-index"
        );

        let retired = catalog
            .next_maintenance_page(IndexMaintenancePhase::Retired, None, 1)
            .unwrap();
        assert!(retired.selected);
        assert_eq!(
            retired.position.as_ref().unwrap().index_id().as_str(),
            "c-index"
        );
        assert_eq!(
            retired.position.as_ref().unwrap().generation(),
            Generation(1)
        );
    }

    #[test]
    fn maintenance_epoch_ignores_watermarks_but_tracks_eligibility() {
        let catalog = IndexCatalog::default();
        let initial = catalog.maintenance_epoch().unwrap();
        let mut record = crate::tests::record(1, 10);
        record.descriptor.id = IndexId::parse("epoch-index").unwrap();
        catalog.register(record.clone()).unwrap();
        assert_eq!(catalog.maintenance_epoch().unwrap(), initial);

        let watermark = IndexWatermark {
            delta_seq: CommitSeq(10),
            ..record.watermark
        };
        catalog
            .mark_ready(&record.descriptor.id, Generation(1), watermark)
            .unwrap();
        let ready = catalog.maintenance_epoch().unwrap();
        assert_ne!(ready, initial);
        catalog
            .advance_generation(&record.descriptor.id, Generation(1), CommitSeq(11))
            .unwrap();
        assert_eq!(catalog.maintenance_epoch().unwrap(), ready);
        catalog
            .activate(&record.descriptor.id, Generation(1), None, CommitSeq(11))
            .unwrap();
        assert_ne!(catalog.maintenance_epoch().unwrap(), ready);
    }

    #[test]
    fn lifecycle_pages_ignore_continuously_appended_building_tail() {
        let catalog = IndexCatalog::default();
        publish_ready(&catalog, "a-ready", 1);
        publish_ready(&catalog, "z-ready", 1);

        let first = catalog
            .next_maintenance_page(IndexMaintenancePhase::Ready, None, 1)
            .unwrap();
        assert_eq!(
            first.position.as_ref().unwrap().index_id().as_str(),
            "a-ready"
        );
        for ordinal in 0..128 {
            let mut record = crate::tests::record(1, 10);
            record.descriptor.id = IndexId::parse(format!("m-building-{ordinal:03}")).unwrap();
            catalog.register(record).unwrap();
        }

        let second = catalog
            .next_maintenance_page(IndexMaintenancePhase::Ready, first.position.as_ref(), 1)
            .unwrap();
        assert_eq!(second.examined, 1);
        assert!(second.selected);
        assert_eq!(
            second.position.as_ref().unwrap().index_id().as_str(),
            "z-ready"
        );
        let complete = catalog
            .next_maintenance_page(IndexMaintenancePhase::Ready, second.position.as_ref(), 1)
            .unwrap();
        assert_eq!(complete.examined, 0);
        assert!(complete.complete);
    }

    #[test]
    fn lifecycle_page_rejects_derived_authority_corruption() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("derived-corruption").unwrap();
        let mut record = crate::tests::record(1, 10);
        record.descriptor.id = id.clone();
        catalog.register(record).unwrap();
        catalog
            .state
            .write()
            .unwrap()
            .ready
            .insert((id, Generation(1)));
        assert_eq!(
            catalog
                .next_maintenance_page(IndexMaintenancePhase::Ready, None, 1)
                .unwrap_err()
                .code,
            "CATALOG_FRONTIER_CORRUPT"
        );
    }
}
