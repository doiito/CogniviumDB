use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

use crate::build_metrics::{
    ExternalBuildStage, PagedFullTextBuildMetrics, PagedFullTextBuildMetricsSnapshot,
};

#[derive(Debug, Default)]
struct Counters {
    external_build: PagedFullTextBuildMetrics,
    directory_reads: AtomicU64,
    directory_bytes: AtomicU64,
    data_reads: AtomicU64,
    data_bytes: AtomicU64,
    pages_verified: AtomicU64,
    compressed_pages: AtomicU64,
    checksum_bytes: AtomicU64,
    checksum_failures: AtomicU64,
    documents_examined: AtomicU64,
    positions_examined: AtomicU64,
    budget_failures: AtomicU64,
}

#[derive(Debug, Clone, Default)]
pub struct PagedFullTextMetrics(Arc<Counters>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PagedFullTextMetricsSnapshot {
    pub external_build: PagedFullTextBuildMetricsSnapshot,
    pub directory_reads: u64,
    pub directory_bytes: u64,
    pub data_reads: u64,
    pub data_bytes: u64,
    pub pages_verified: u64,
    pub compressed_pages: u64,
    pub checksum_bytes: u64,
    pub checksum_failures: u64,
    pub documents_examined: u64,
    pub positions_examined: u64,
    pub budget_failures: u64,
}

impl PagedFullTextMetrics {
    #[cfg(feature = "benchmark-internals")]
    #[doc(hidden)]
    pub fn without_external_build_timing() -> Self {
        Self(Arc::new(Counters {
            external_build: PagedFullTextBuildMetrics::disabled(),
            ..Counters::default()
        }))
    }

    pub fn snapshot(&self) -> PagedFullTextMetricsSnapshot {
        let value = &self.0;
        PagedFullTextMetricsSnapshot {
            external_build: value.external_build.snapshot(),
            directory_reads: value.directory_reads.load(Ordering::Relaxed),
            directory_bytes: value.directory_bytes.load(Ordering::Relaxed),
            data_reads: value.data_reads.load(Ordering::Relaxed),
            data_bytes: value.data_bytes.load(Ordering::Relaxed),
            pages_verified: value.pages_verified.load(Ordering::Relaxed),
            compressed_pages: value.compressed_pages.load(Ordering::Relaxed),
            checksum_bytes: value.checksum_bytes.load(Ordering::Relaxed),
            checksum_failures: value.checksum_failures.load(Ordering::Relaxed),
            documents_examined: value.documents_examined.load(Ordering::Relaxed),
            positions_examined: value.positions_examined.load(Ordering::Relaxed),
            budget_failures: value.budget_failures.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn measure_external_build<T>(
        &self,
        operation: impl FnOnce() -> cognivium_common::Result<T>,
    ) -> cognivium_common::Result<T> {
        self.0.external_build.measure_total(operation)
    }

    pub(crate) fn measure_external_stage<T>(
        &self,
        stage: ExternalBuildStage,
        operation: impl FnOnce() -> cognivium_common::Result<T>,
    ) -> cognivium_common::Result<T> {
        self.0.external_build.measure_stage(stage, operation)
    }

    pub(crate) fn directory_read(&self, bytes: usize) {
        add(&self.0.directory_reads, 1);
        add(&self.0.directory_bytes, bytes as u64);
    }

    pub(crate) fn data_read(&self, bytes: usize) {
        add(&self.0.data_reads, 1);
        add(&self.0.data_bytes, bytes as u64);
    }

    pub(crate) fn page_verified(&self, encoded: usize, compressed: bool) {
        add(&self.0.pages_verified, 1);
        add(&self.0.checksum_bytes, encoded as u64);
        if compressed {
            add(&self.0.compressed_pages, 1);
        }
    }

    pub(crate) fn decoded_checksum(&self, bytes: usize) {
        add(&self.0.checksum_bytes, bytes as u64);
    }

    pub(crate) fn checksum_failure(&self) {
        add(&self.0.checksum_failures, 1);
    }

    pub(crate) fn examined(&self, documents: usize, positions: usize) {
        add(&self.0.documents_examined, documents as u64);
        add(&self.0.positions_examined, positions as u64);
    }

    pub(crate) fn budget_failure(&self) {
        add(&self.0.budget_failures, 1);
    }
}

fn add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}
