//! Coordinate only cold builds. Each waiter owns its query deadline and
//! consumes a completed summary or scans independently after a failed build.
use super::{Cache, MAX_SNAPSHOTS, MemoryReservation, VisibilityDomain};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

struct Active {
    tenant: String,
    domain: VisibilityDomain,
    snapshot: u64,
    _owner: MemoryReservation,
}

#[derive(Default)]
pub(super) struct Builds {
    slots: Mutex<[Option<Arc<Active>>; MAX_SNAPSHOTS]>,
    changed: Condvar,
}

pub(in crate::engine::query) struct Permit<'a> {
    builds: &'a Builds,
    index: usize,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if let Ok(mut slots) = self.builds.slots.lock() {
            slots[self.index] = None;
        }
        self.builds.changed.notify_all();
    }
}

impl Cache {
    /// One attempt per reader. Independent readers may proceed immediately
    /// if the table is full or the optional key reservation was refused.
    pub(in crate::engine::query) fn coordinate<E>(
        &self,
        tenant: &str,
        domain: VisibilityDomain,
        snapshot: u64,
        mut check: impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Permit<'_>>, E> {
        let builds = &self.builds;
        let matches = |item: &Arc<Active>| {
            item.snapshot == snapshot && item.domain == domain && item.tenant == tenant
        };
        let Ok(mut slots) = builds.slots.lock() else {
            return Ok(None);
        };
        if let Some(index) = slots
            .iter()
            .position(|item| item.as_ref().is_some_and(matches))
        {
            let original = slots[index].clone().expect("matching slot");
            while slots[index]
                .as_ref()
                .is_some_and(|entry| Arc::ptr_eq(entry, &original))
            {
                let Ok((next, _)) = builds.changed.wait_timeout(slots, Duration::from_millis(2))
                else {
                    return Ok(None);
                };
                drop(next);
                check()?;
                let Ok(next) = builds.slots.lock() else {
                    return Ok(None);
                };
                slots = next;
            }
            return Ok(None);
        }
        let Some(index) = slots.iter().position(Option::is_none) else {
            return Ok(None);
        };
        let Ok(owner) = self.budget.reserve(size_of::<Active>() + 64 + tenant.len()) else {
            return Ok(None);
        };
        slots[index] = Some(Arc::new(Active {
            tenant: tenant.to_owned(),
            domain,
            snapshot,
            _owner: owner,
        }));
        Ok(Some(Permit { builds, index }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use VisibilityDomain::{Claims, Resources};
    use cognivium_common::SharedMemoryBudget;

    #[test]
    fn first_build_separates_scope_and_waiter_cancellation_and_refunds() {
        let memory = SharedMemoryBudget::new(16 << 20);
        let cache = Cache::new(&memory);
        let acquire = |tenant: &str, domain, snapshot| {
            cache
                .coordinate(tenant, domain, snapshot, || Ok::<(), ()>(()))
                .unwrap()
        };
        let first = acquire("a", Claims, 1).unwrap();
        assert!(acquire("b", Claims, 1).is_some());
        assert!(acquire("a", Resources, 1).is_some());
        assert!(acquire("a", Claims, 2).is_some());
        assert!(
            cache
                .coordinate("a", Claims, 1, || Err("cancelled"))
                .is_err()
        );
        let mut owner = Some(first);
        assert!(
            cache
                .coordinate("a", Claims, 1, || {
                    // No build lock held during a reader's cancellation callback.
                    drop(owner.take());
                    Ok::<(), ()>(())
                })
                .unwrap()
                .is_none()
        );
        assert!(acquire("a", Claims, 1).is_some());
        let active = (0..MAX_SNAPSHOTS as u64)
            .map(|seq| acquire("a", Claims, seq).unwrap())
            .collect::<Vec<_>>();
        assert!(acquire("a", Resources, 3).is_none());
        drop(active);
        assert_eq!(memory.usage().used, 0);
        let tiny = Cache::new(&SharedMemoryBudget::new(32));
        assert!(
            tiny.coordinate("a", Claims, 1, || Ok::<(), ()>(()))
                .unwrap()
                .is_none()
        );
    }
}
