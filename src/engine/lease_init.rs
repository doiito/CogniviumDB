//! Per-generation fallible initialization. Pin the slot in the reclaim registry
//! first, then release every database lock before waiting for another opener.
use super::{Result, lock_error};
use std::sync::{Mutex, OnceLock};

pub(super) struct LeaseInit<T, P = ()> {
    opening: Mutex<Option<P>>,
    ready: OnceLock<T>,
}

impl<T> LeaseInit<T> {
    pub(super) fn new() -> Self {
        Self::pending(())
    }
    pub(super) fn ensure(&self, open: impl FnOnce() -> Result<T>) -> Result<()> {
        self.ensure_with(|_| open())
    }
}

impl<T, P> LeaseInit<T, P> {
    pub(super) fn pending(input: P) -> Self {
        Self {
            opening: Mutex::new(Some(input)),
            ready: OnceLock::new(),
        }
    }

    pub(super) fn ensure_with(&self, open: impl FnOnce(&P) -> Result<T>) -> Result<()> {
        if self.ready.get().is_none() {
            let mut guard = self.opening.lock().map_err(lock_error)?;
            if let Some(input) = guard.as_ref() {
                let value = open(input)?;
                self.ready.get_or_init(|| value);
                // Release the catalog bindings and their reservations once.
                *guard = None;
            }
        }
        Ok(())
    }

    pub(super) fn get(&self) -> &T {
        self.ready
            .get()
            .expect("only initialized leases are returned to callers")
    }
}
