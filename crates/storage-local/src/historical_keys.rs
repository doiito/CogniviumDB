//! Original-pool ownership of historical physical inputs and Control versions.
use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct State {
    owners: usize,
    epoch: u64,
    invalid: bool,
}

pub(crate) struct HistoricalKeyOwners {
    state: Mutex<State>,
    account: SharedMemoryBudget,
    _memory: MemoryReservation,
}

pub(crate) struct HistoricalKeyLease {
    registry: Arc<HistoricalKeyOwners>,
    registered: bool,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for HistoricalKeyOwners {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoricalKeyOwners")
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for HistoricalKeyLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoricalKeyLease").finish_non_exhaustive()
    }
}

fn reserve<T>(account: &SharedMemoryBudget) -> Result<MemoryReservation> {
    let bytes = size_of::<T>()
        .checked_add(2 * size_of::<usize>())
        .and_then(|n| n.checked_add(size_of::<[usize; 8]>()))
        .ok_or_else(invalid)?;
    account.reserve(bytes).map_err(|_| StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "historical key owner exceeds its original memory budget".into(),
        retryable: true,
    })
}

impl HistoricalKeyOwners {
    pub(crate) fn new(account: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let memory = reserve::<Self>(account)?;
        Ok(Arc::new(Self {
            state: Mutex::new(State::default()),
            account: account.clone(),
            _memory: memory,
        }))
    }

    pub(crate) fn lease(
        self: &Arc<Self>,
        historical: bool,
    ) -> Result<Option<Arc<HistoricalKeyLease>>> {
        if !historical {
            return Ok(None);
        }
        let memory = reserve::<HistoricalKeyLease>(&self.account)?;
        let mut lease = Arc::new(HistoricalKeyLease {
            registry: self.clone(),
            registered: false,
            _memory: memory,
        });
        let mut state = self.state.lock().map_err(|_| invalid())?;
        if state.invalid {
            return Err(invalid());
        }
        let owners = state.owners.checked_add(1).ok_or_else(invalid)?;
        let epoch = state.epoch.checked_add(1).ok_or_else(invalid)?;
        state.owners = owners;
        state.epoch = epoch;
        Arc::get_mut(&mut lease)
            .expect("private historical lease")
            .registered = true;
        drop(state);
        Ok(Some(lease))
    }

    pub(crate) fn snapshot(&self) -> Result<(usize, u64)> {
        let state = self.state.lock().map_err(|_| invalid())?;
        if state.invalid {
            return Err(invalid());
        }
        Ok((state.owners, state.epoch))
    }
}

impl Drop for HistoricalKeyLease {
    fn drop(&mut self) {
        if !self.registered {
            return;
        }
        let Ok(mut state) = self.registry.state.lock() else {
            return;
        };
        let Some(owners) = state.owners.checked_sub(1) else {
            state.invalid = true;
            return;
        };
        let Some(epoch) = state.epoch.checked_add(1) else {
            state.invalid = true;
            return;
        };
        state.owners = owners;
        state.epoch = epoch;
    }
}

fn invalid() -> StableError {
    StableError::new(
        "STORAGE_KEY_OWNERS_UNTRUSTED",
        "historical key owner accounting is unavailable",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_account_exact_short_clone_last_drop_and_epoch_are_balanced() {
        let memory = SharedMemoryBudget::new(65536);
        let owners = HistoricalKeyOwners::new(&memory).unwrap();
        let baseline = memory.usage().used;
        assert!(owners.lease(false).unwrap().is_none());
        assert_eq!(owners.snapshot().unwrap(), (0, 0));
        let lease = owners.lease(true).unwrap().unwrap();
        let fee = memory.usage().used - baseline;
        assert!(fee > 0);
        let clone = lease.clone();
        drop(lease);
        assert_eq!(owners.snapshot().unwrap(), (1, 1));
        drop(clone);
        assert_eq!(owners.snapshot().unwrap(), (0, 2));
        assert_eq!(memory.usage().used, baseline);
        let exact = memory
            .reserve(memory.usage().limit - baseline - fee)
            .unwrap();
        let lease = owners.lease(true).unwrap().unwrap();
        assert_eq!(memory.usage().used, memory.usage().limit);
        drop(lease);
        drop(exact);
        let short = memory
            .reserve(memory.usage().limit - baseline - fee + 1)
            .unwrap();
        let before = owners.snapshot().unwrap();
        assert_eq!(
            owners.lease(true).unwrap_err().code,
            "STORAGE_MANIFEST_MEMORY"
        );
        assert_eq!(owners.snapshot().unwrap(), before);
        drop(short);
        drop(owners);
        assert_eq!(memory.usage().used, 0);
    }
    #[test]
    fn poisoned_key_owner_account_never_reports_zero_or_readiness_and_refunds_on_last_drop() {
        let memory = SharedMemoryBudget::new(65536);
        let owners = HistoricalKeyOwners::new(&memory).unwrap();
        let lease = owners.lease(true).unwrap().unwrap();
        let poisoning = owners.clone();
        let panic = std::panic::catch_unwind(move || {
            let _guard = poisoning.state.lock().unwrap();
            panic!("key owner poison");
        });
        assert!(panic.is_err());
        assert_eq!(
            owners.snapshot().unwrap_err().code,
            "STORAGE_KEY_OWNERS_UNTRUSTED"
        );
        drop(lease);
        assert!(owners.snapshot().is_err());
        drop(owners);
        assert_eq!(memory.usage().used, 0);
    }
}
