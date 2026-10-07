use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::cache::CacheUsage;
use serde::Serialize;

/// Cache LRU counters include insertion lookups. Only `document_hits` means a
/// validated model result was reused. No text, keys or model identifiers escape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct DocumentReuseSnapshot {
    pub enabled: bool,
    pub document_hits: u64,
    pub document_misses: u64,
    pub digest_collisions: u64,
    pub cache_errors: u64,
    pub cache: CacheUsage,
}

#[derive(Debug, Default)]
pub(crate) struct Metrics {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub collisions: AtomicU64,
    pub errors: AtomicU64,
}

impl Metrics {
    pub fn snapshot(&self, cache: CacheUsage) -> DocumentReuseSnapshot {
        DocumentReuseSnapshot {
            enabled: true,
            document_hits: self.hits.load(Ordering::Relaxed),
            document_misses: self.misses.load(Ordering::Relaxed),
            digest_collisions: self.collisions.load(Ordering::Relaxed),
            cache_errors: self.errors.load(Ordering::Relaxed),
            cache,
        }
    }
}

pub(crate) fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}
