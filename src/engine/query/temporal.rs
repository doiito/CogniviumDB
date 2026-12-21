//! Exact SQL interval summaries scoped to an open Database. No WAL or
//! write-path state. Only completed, immutable snapshots may be reused.
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_sql_datafusion::VisibilityDomain;
use std::sync::{Arc, Mutex};

pub(super) const MIN_ROWS: usize = 32;
pub(super) const MAX_CHANGED: usize = 128;
const MAX_SNAPSHOTS: usize = 16;
const MAX_EVENTS: usize = 131_072;
const MAX_PATCH: usize = 1024;
const INITIAL: usize = 128;

type Event = (i64, i64);
mod builds;

#[derive(Debug)]
struct Layer {
    // Sorted breakpoints, with the level *including* that breakpoint.
    levels: Vec<Event>,
    _owner: MemoryReservation,
}

impl Layer {
    // Keep a position per reader, never on the shared snapshot. Skip a
    // short run of nearby events cheaply, but never walk a long gap.
    fn cursor(&self) -> impl FnMut(i64) -> i64 + '_ {
        let levels = &self.levels;
        let mut end = 0usize;
        move |time| {
            if end > 0 && levels[end - 1].0 > time {
                end = levels.partition_point(|e| e.0 <= time);
            } else if levels.get(end).is_some_and(|e| e.0 <= time) {
                let rest = &levels[end..];
                if rest.get(7).is_some_and(|e| e.0 <= time) {
                    end += 8 + rest[8..].partition_point(|e| e.0 <= time);
                } else {
                    end += rest.iter().take_while(|e| e.0 <= time).count();
                }
            }
            end.checked_sub(1).map_or(0, |i| levels[i].1)
        }
    }

    #[cfg(test)]
    fn at(&self, time: i64) -> i64 {
        let end = self.levels.partition_point(|e| e.0 <= time);
        end.checked_sub(1).map_or(0, |i| self.levels[i].1)
    }
}

#[derive(Debug)]
pub(super) struct Summary {
    tenant: String,
    domain: VisibilityDomain,
    pub(super) snapshot: u64,
    pub(super) versions: usize,
    base: Arc<Layer>,
    patch: Option<Arc<Layer>>,
    _owner: MemoryReservation,
}

impl Summary {
    pub(super) fn counts(&self) -> impl FnMut(i64) -> Option<i64> + '_ {
        let mut base = self.base.cursor();
        let mut patch = self.patch.as_deref().map(Layer::cursor);
        move |time| {
            base(time)
                .checked_add(patch.as_mut().map_or(0, |p| p(time)))
                .filter(|v| *v >= 0)
        }
    }

    #[cfg(test)]
    pub(super) fn count(&self, time: i64) -> Option<i64> {
        self.base
            .at(time)
            .checked_add(self.patch.as_ref().map_or(0, |p| p.at(time)))
            .filter(|v| *v >= 0)
    }
}

pub(in crate::engine) struct Cache {
    budget: SharedMemoryBudget,
    builds: builds::Builds,
    // Most recent access first. Database identity is implicit in this owner.
    entries: Mutex<[Option<Arc<Summary>>; MAX_SNAPSHOTS]>,
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cache")
            .field("budget", &self.budget.usage())
            .finish_non_exhaustive()
    }
}
impl Cache {
    pub(in crate::engine) fn new(parent: &SharedMemoryBudget) -> Self {
        Self {
            budget: parent.child((8 << 20).min(parent.usage().limit / 64)),
            builds: Default::default(),
            entries: Mutex::new(Default::default()),
        }
    }

    pub(super) fn latest(
        &self,
        tenant: &str,
        domain: VisibilityDomain,
        snapshot: u64,
    ) -> Option<Arc<Summary>> {
        let mut entries = self.entries.lock().ok()?;
        let i = entries
            .iter()
            .enumerate()
            .filter_map(|(i, entry)| Some((i, entry.as_deref()?)))
            .filter(|(_, s)| s.domain == domain && s.tenant == tenant && s.snapshot <= snapshot)
            .max_by_key(|(_, s)| s.snapshot)?
            .0;
        entries[..=i].rotate_right(1);
        entries[0].clone()
    }

    pub(super) fn builder(&self) -> Option<Builder> {
        Builder::new(&self.budget)
    }

    /// Caller has verified the complete version tail since `old` and
    /// found no changes to this tenant in this domain.
    pub(super) fn advance(
        &self,
        old: &Summary,
        snapshot: u64,
        versions: usize,
    ) -> Option<Arc<Summary>> {
        if snapshot <= old.snapshot || versions < old.versions {
            return None;
        }
        let owner = self.budget.reserve(256 + old.tenant.len()).ok()?;
        Some(Arc::new(Summary {
            tenant: old.tenant.clone(),
            domain: old.domain,
            snapshot,
            versions,
            base: old.base.clone(),
            patch: old.patch.clone(),
            _owner: owner,
        }))
    }

    // On reaching the delta cap, fold the old layers into the next base.
    // The previous generation is never changed, even on allocation failure.
    pub(super) fn extend(&self, old: &Summary, changed: usize) -> Option<Builder> {
        let mut builder = self.builder()?;
        let old_patch = old.patch.as_ref().map_or(0, |p| p.levels.len());
        if old_patch + changed * 4 > MAX_PATCH {
            builder.copy(&old.base)?;
        } else {
            builder.shared = Some(old.base.clone());
        }
        if let Some(patch) = &old.patch {
            builder.copy(patch)?;
        }
        builder.make_room(changed.checked_mul(4)?)?;
        Some(builder)
    }

    pub(super) fn publish(&self, summary: Arc<Summary>) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        if entries.iter().flatten().any(|s| {
            s.domain == summary.domain
                && s.snapshot == summary.snapshot
                && s.tenant == summary.tenant
        }) {
            return;
        }
        entries.rotate_right(1);
        entries[0] = Some(summary);
    }

    pub(super) fn evict(&self) {
        if let Ok(mut entries) = self.entries.try_lock() {
            entries.fill(None);
        }
    }
}

pub(super) struct Builder {
    budget: SharedMemoryBudget,
    shared: Option<Arc<Layer>>,
    layer: Layer,
}

impl Builder {
    fn new(budget: &SharedMemoryBudget) -> Option<Self> {
        Some(Self {
            budget: budget.clone(),
            shared: None,
            layer: Layer {
                levels: Vec::new(),
                _owner: budget.reserve(128).ok()?,
            },
        })
    }

    fn copy(&mut self, layer: &Layer) -> Option<()> {
        let mut previous = 0;
        for &(time, level) in &layer.levels {
            self.event(time, level.checked_sub(previous)?)?;
            previous = level;
        }
        Some(())
    }

    fn make_room(&mut self, count: usize) -> Option<()> {
        let events = &mut self.layer.levels;
        if events.len().checked_add(count)? > MAX_EVENTS {
            coalesce(events)?;
            if events.len() > MAX_EVENTS / 2 || count > MAX_EVENTS / 2 {
                return None;
            }
        }
        if events.len() + count > events.capacity() {
            let next = (2 * events.len())
                .max(events.len() + count)
                .clamp(INITIAL, MAX_EVENTS);
            // Charge both allocations across a resize, including Vec capacity.
            let fee = self.budget.reserve(128 + next * size_of::<Event>()).ok()?;
            let mut grown = Vec::new();
            grown.try_reserve_exact(next).ok()?;
            if grown.capacity() > next {
                return None;
            }
            grown.extend_from_slice(events);
            *events = grown;
            self.layer._owner = fee;
        }
        Some(())
    }
    fn event(&mut self, time: i64, value: i64) -> Option<()> {
        // Two adjacent breakpoints also cover a repeated closed-open
        // interval. Preserve signed withdrawals, including a zero net change.
        if let Some((_, delta)) = self
            .layer
            .levels
            .iter_mut()
            .rev()
            .take(2)
            .find(|e| e.0 == time)
        {
            *delta = delta.checked_add(value)?;
            return Some(());
        }
        self.make_room(1)?;
        self.layer.levels.push((time, value));
        Some(())
    }

    pub(super) fn interval(
        &mut self,
        from: Option<i64>,
        until: Option<i64>,
        change: i64,
    ) -> Option<()> {
        let start = from.unwrap_or(i64::MIN);
        if until.is_some_and(|t| t <= start) {
            return Some(());
        }
        self.event(start, change)?;
        if let Some(end) = until {
            self.event(end, -change)?;
        }
        Some(())
    }

    pub(super) fn finish(
        mut self,
        tenant: &str,
        domain: VisibilityDomain,
        snapshot: u64,
        versions: usize,
    ) -> Option<Arc<Summary>> {
        let mut total = 0_i64;
        let events = &mut self.layer.levels;
        coalesce(events)?;
        for event in events {
            total = total.checked_add(event.1)?;
            if self.shared.is_none() && total < 0 {
                return None;
            }
            event.1 = total;
        }
        let owner = self.budget.reserve(256 + tenant.len()).ok()?;
        let (base, patch) = match self.shared {
            Some(base) => (base, Some(Arc::new(self.layer))),
            None => (Arc::new(self.layer), None),
        };
        Some(Arc::new(Summary {
            tenant: tenant.to_owned(),
            domain,
            snapshot,
            versions,
            base,
            patch,
            _owner: owner,
        }))
    }
}

fn coalesce(events: &mut Vec<Event>) -> Option<()> {
    events.sort_unstable_by_key(|e| e.0);
    let mut write = 0usize;
    for read in 0..events.len() {
        let (time, delta) = events[read];
        if write > 0 && events[write - 1].0 == time {
            let slot = &mut events[write - 1].1;
            *slot = slot.checked_add(delta)?;
        } else {
            events[write] = (time, delta);
            write += 1;
        }
    }
    events.truncate(write);
    events.retain(|e| e.1 != 0);
    Some(())
}

#[cfg(test)]
mod tests;
