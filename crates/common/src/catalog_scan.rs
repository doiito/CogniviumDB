//! Bounded borrowed windows. Cursors are progress, never mutation authority.
use crate::{MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError};
use std::{mem::size_of, sync::Arc};

pub const MAX_CATALOG_SCAN_EXAMINED: usize = 256;

/// Not Clone/Serialize: each owned after/upper/context retains its own fee.
#[derive(Debug)]
pub struct CatalogScanCursor<K, C, I = ()> {
    identity: Arc<I>,
    after: K,
    upper: K,
    context: C,
    _memory: MemoryReservation,
}

impl<K, C, I> CatalogScanCursor<K, C, I> {
    pub fn after(&self) -> &K {
        &self.after
    }

    pub fn upper(&self) -> &K {
        &self.upper
    }
}

#[derive(Debug)]
pub struct CatalogScanProgress<K, C, I = ()> {
    pub examined: usize,
    pub matched: usize,
    continuation: Option<CatalogScanCursor<K, C, I>>,
}

impl<K, C, I> CatalogScanProgress<K, C, I> {
    pub fn continuation(&self) -> Option<&CatalogScanCursor<K, C, I>> {
        self.continuation.as_ref()
    }

    /// Transfers the charged owner, never just its heap keys.
    pub fn into_continuation(self) -> Option<CatalogScanCursor<K, C, I>> {
        self.continuation
    }
}

/// Concrete adapters bound cloneable key/context heap before calling this.
/// The range must be (cursor.after, cursor.upper] on continuation. The visitor
/// borrows each record only during the call and must not do I/O or reenter.
#[derive(Debug)]
pub struct CatalogScanRequest<'a, K, C, I = ()> {
    pub identity: &'a Arc<I>,
    pub after: Option<&'a CatalogScanCursor<K, C, I>>,
    pub context: &'a C,
    pub maximum_examined: usize,
    pub maximum_key_heap_bytes: usize,
    pub context_heap_bytes: usize,
}

impl<K, C: PartialEq, I> CatalogScanRequest<'_, K, C, I> {
    pub fn validate(&self, work: &ResourceBudget) -> Result<()> {
        if !(1..=MAX_CATALOG_SCAN_EXAMINED).contains(&self.maximum_examined)
            || self.maximum_key_heap_bytes > 64 * 1024
            || self.context_heap_bytes > 64 * 1024
        {
            return Err(error("CATALOG_SCAN_LIMIT", "invalid bounded scan shape"));
        }
        if let Some(cursor) = self.after
            && (!Arc::ptr_eq(self.identity, &cursor.identity) || *self.context != cursor.context)
        {
            return Err(error(
                "CATALOG_SCAN_CURSOR",
                "catalog instance or complete scan context differs",
            ));
        }
        work.check_deadline()?;
        if work.remaining_candidates() == 0 {
            return Err(error(
                "BUDGET_EXCEEDED",
                "scan requires candidate allowance",
            ));
        }
        Ok(())
    }
}

pub fn visit_window<'a, K: Ord + Clone + 'a, C: PartialEq + Clone, V: 'a, I>(
    request: CatalogScanRequest<'a, K, C, I>,
    mut entries: impl DoubleEndedIterator<Item = (&'a K, &'a V)> + Clone,
    memory: &SharedMemoryBudget,
    work: &mut ResourceBudget,
    key_heap_bytes: impl Fn(&K) -> usize,
    mut visitor: impl FnMut(&K, &V) -> Result<bool>,
) -> Result<CatalogScanProgress<K, C, I>> {
    request.validate(work)?;
    let Some(upper) = request
        .after
        .map(CatalogScanCursor::upper)
        .or_else(|| entries.clone().next_back().map(|(key, _)| key))
    else {
        return Ok(CatalogScanProgress {
            examined: 0,
            matched: 0,
            continuation: None,
        });
    };
    if key_heap_bytes(upper) > request.maximum_key_heap_bytes {
        return Err(error(
            "CATALOG_SCAN_KEY",
            "upper key exceeds declared heap bound",
        ));
    }
    let charge = request
        .maximum_key_heap_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(request.context_heap_bytes))
        .and_then(|bytes| bytes.checked_add(size_of::<CatalogScanCursor<K, C, I>>() + 128))
        .ok_or_else(|| error("CATALOG_SCAN_MEMORY", "cursor charge overflows"))?;
    // Admit before visitor or any cursor key clone. Released even on unwind.
    let reservation = memory.reserve(charge)?;
    let mut examined = 0;
    let mut matched = 0;
    let mut last = None;
    while examined < request.maximum_examined {
        let Some((key, value)) = entries.next() else {
            break;
        };
        if key > upper
            || request.after.is_some_and(|cursor| key <= cursor.after())
            || last.is_some_and(|previous| key <= previous)
        {
            return Err(error(
                "CATALOG_SCAN_RANGE",
                "adapter supplied an out-of-window key",
            ));
        }
        work.consume_candidates(1)?;
        if key_heap_bytes(key) > request.maximum_key_heap_bytes {
            return Err(error(
                "CATALOG_SCAN_KEY",
                "visited key exceeds declared heap bound",
            ));
        }
        examined += 1;
        if visitor(key, value)? {
            matched += 1;
        }
        last = Some(key);
    }
    work.check_deadline()?;
    let continuation = last
        .filter(|last| *last < upper)
        .map(|after| CatalogScanCursor {
            identity: request.identity.clone(),
            after: after.clone(),
            upper: upper.clone(),
            context: request.context.clone(),
            _memory: reservation,
        });
    Ok(CatalogScanProgress {
        examined,
        matched,
        continuation,
    })
}

fn error(code: &str, message: &str) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests;
