use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

#[derive(Debug, Default)]
struct PagedVectorMetricsInner {
    directory_read_calls: AtomicU64,
    directory_read_bytes: AtomicU64,
    route_read_calls: AtomicU64,
    route_read_bytes: AtomicU64,
    route_nodes_verified: AtomicU64,
    data_source_read_calls: AtomicU64,
    data_source_read_bytes: AtomicU64,
    pages_read: AtomicU64,
    pages_verified: AtomicU64,
    encoded_bytes: AtomicU64,
    decoded_bytes: AtomicU64,
    raw_pages: AtomicU64,
    compressed_pages: AtomicU64,
    checksum_bytes: AtomicU64,
    checksum_failures: AtomicU64,
    tenant_records_scanned: AtomicU64,
    overlay_records_scanned: AtomicU64,
    rerank_candidates: AtomicU64,
    rerank_unique_candidates: AtomicU64,
    rerank_matched_candidates: AtomicU64,
    rerank_distinct_pages: AtomicU64,
    rerank_data_extents: AtomicU64,
    rerank_target_page_bytes: AtomicU64,
    rerank_gap_bytes: AtomicU64,
    quantized_queries: AtomicU64,
    quantized_code_records: AtomicU64,
    quantized_code_pages: AtomicU64,
    quantized_code_extents: AtomicU64,
    quantized_code_bytes: AtomicU64,
    budget_aborts: AtomicU64,
    deadline_aborts: AtomicU64,
}

/// Process-lifetime counters shared by every generation of a paged vector provider.
#[derive(Debug, Clone, Default)]
pub struct PagedVectorMetrics {
    inner: Arc<PagedVectorMetricsInner>,
}

/// Monotonic paged-vector HDD I/O and verification counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PagedVectorMetricsSnapshot {
    pub directory_read_calls: u64,
    pub directory_read_bytes: u64,
    pub route_read_calls: u64,
    pub route_read_bytes: u64,
    pub route_nodes_verified: u64,
    pub data_source_read_calls: u64,
    pub data_source_read_bytes: u64,
    pub pages_read: u64,
    pub pages_verified: u64,
    pub encoded_bytes: u64,
    pub decoded_bytes: u64,
    pub raw_pages: u64,
    pub compressed_pages: u64,
    pub checksum_bytes: u64,
    pub checksum_failures: u64,
    pub tenant_records_scanned: u64,
    pub overlay_records_scanned: u64,
    pub rerank_candidates: u64,
    pub rerank_unique_candidates: u64,
    pub rerank_matched_candidates: u64,
    pub rerank_distinct_pages: u64,
    pub rerank_data_extents: u64,
    pub rerank_target_page_bytes: u64,
    pub rerank_gap_bytes: u64,
    pub quantized_queries: u64,
    pub quantized_code_records: u64,
    pub quantized_code_pages: u64,
    pub quantized_code_extents: u64,
    pub quantized_code_bytes: u64,
    pub budget_aborts: u64,
    pub deadline_aborts: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RerankMetricUpdate {
    pub(crate) candidates: usize,
    pub(crate) unique_candidates: usize,
    pub(crate) matched_candidates: usize,
    pub(crate) distinct_pages: usize,
    pub(crate) data_extents: usize,
    pub(crate) target_page_bytes: u64,
    pub(crate) gap_bytes: u64,
}

impl PagedVectorMetrics {
    pub fn snapshot(&self) -> PagedVectorMetricsSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        PagedVectorMetricsSnapshot {
            directory_read_calls: load(&self.inner.directory_read_calls),
            directory_read_bytes: load(&self.inner.directory_read_bytes),
            route_read_calls: load(&self.inner.route_read_calls),
            route_read_bytes: load(&self.inner.route_read_bytes),
            route_nodes_verified: load(&self.inner.route_nodes_verified),
            data_source_read_calls: load(&self.inner.data_source_read_calls),
            data_source_read_bytes: load(&self.inner.data_source_read_bytes),
            pages_read: load(&self.inner.pages_read),
            pages_verified: load(&self.inner.pages_verified),
            encoded_bytes: load(&self.inner.encoded_bytes),
            decoded_bytes: load(&self.inner.decoded_bytes),
            raw_pages: load(&self.inner.raw_pages),
            compressed_pages: load(&self.inner.compressed_pages),
            checksum_bytes: load(&self.inner.checksum_bytes),
            checksum_failures: load(&self.inner.checksum_failures),
            tenant_records_scanned: load(&self.inner.tenant_records_scanned),
            overlay_records_scanned: load(&self.inner.overlay_records_scanned),
            rerank_candidates: load(&self.inner.rerank_candidates),
            rerank_unique_candidates: load(&self.inner.rerank_unique_candidates),
            rerank_matched_candidates: load(&self.inner.rerank_matched_candidates),
            rerank_distinct_pages: load(&self.inner.rerank_distinct_pages),
            rerank_data_extents: load(&self.inner.rerank_data_extents),
            rerank_target_page_bytes: load(&self.inner.rerank_target_page_bytes),
            rerank_gap_bytes: load(&self.inner.rerank_gap_bytes),
            quantized_queries: load(&self.inner.quantized_queries),
            quantized_code_records: load(&self.inner.quantized_code_records),
            quantized_code_pages: load(&self.inner.quantized_code_pages),
            quantized_code_extents: load(&self.inner.quantized_code_extents),
            quantized_code_bytes: load(&self.inner.quantized_code_bytes),
            budget_aborts: load(&self.inner.budget_aborts),
            deadline_aborts: load(&self.inner.deadline_aborts),
        }
    }

    pub(crate) fn record_directory_read(&self, bytes: u64) {
        increment(&self.inner.directory_read_calls, 1);
        increment(&self.inner.directory_read_bytes, bytes);
    }

    pub(crate) fn record_data_source_read(&self, bytes: usize) {
        increment(&self.inner.data_source_read_calls, 1);
        increment(&self.inner.data_source_read_bytes, bytes as u64);
    }

    pub(crate) fn record_route_read(&self, bytes: usize) {
        increment(&self.inner.route_read_calls, 1);
        increment(&self.inner.route_read_bytes, bytes as u64);
    }

    pub(crate) fn record_route_node_verified(&self) {
        increment(&self.inner.route_nodes_verified, 1);
    }

    pub(crate) fn record_page_read(&self, encoded: usize, compressed: bool) {
        increment(&self.inner.pages_read, 1);
        increment(&self.inner.encoded_bytes, encoded as u64);
        let pages = if compressed {
            &self.inner.compressed_pages
        } else {
            &self.inner.raw_pages
        };
        increment(pages, 1);
    }

    pub(crate) fn record_page_decoded(&self, decoded: usize) {
        increment(&self.inner.decoded_bytes, decoded as u64);
    }

    pub(crate) fn record_page_verified(&self) {
        increment(&self.inner.pages_verified, 1);
    }

    pub(crate) fn record_checksum(&self, bytes: usize) {
        increment(&self.inner.checksum_bytes, bytes as u64);
    }

    pub(crate) fn record_checksum_failure(&self) {
        increment(&self.inner.checksum_failures, 1);
    }

    pub(crate) fn record_tenant_records(&self, records: u64) {
        increment(&self.inner.tenant_records_scanned, records);
    }

    pub(crate) fn record_overlay_records(&self, records: usize) {
        increment(&self.inner.overlay_records_scanned, records as u64);
    }

    pub(crate) fn record_rerank(&self, update: RerankMetricUpdate) {
        increment(&self.inner.rerank_candidates, update.candidates as u64);
        increment(
            &self.inner.rerank_unique_candidates,
            update.unique_candidates as u64,
        );
        increment(
            &self.inner.rerank_matched_candidates,
            update.matched_candidates as u64,
        );
        increment(
            &self.inner.rerank_distinct_pages,
            update.distinct_pages as u64,
        );
        increment(&self.inner.rerank_data_extents, update.data_extents as u64);
        increment(
            &self.inner.rerank_target_page_bytes,
            update.target_page_bytes,
        );
        increment(&self.inner.rerank_gap_bytes, update.gap_bytes);
    }

    pub(crate) fn record_quantized_scan(
        &self,
        records: u64,
        pages: usize,
        extents: usize,
        bytes: u64,
    ) {
        increment(&self.inner.quantized_queries, 1);
        increment(&self.inner.quantized_code_records, records);
        increment(&self.inner.quantized_code_pages, pages as u64);
        increment(&self.inner.quantized_code_extents, extents as u64);
        increment(&self.inner.quantized_code_bytes, bytes);
    }

    pub(crate) fn record_error(&self, code: &str) {
        match code {
            "BUDGET_EXCEEDED" => increment(&self.inner.budget_aborts, 1),
            "DEADLINE_EXCEEDED" => increment(&self.inner.deadline_aborts, 1),
            _ => {}
        }
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_are_shared() {
        let metrics = PagedVectorMetrics::default();
        let shared = metrics.clone();
        metrics.record_directory_read(17);
        shared.record_page_read(11, true);
        shared.record_page_decoded(19);
        shared.record_page_verified();
        shared.record_checksum(30);
        metrics.record_error("BUDGET_EXCEEDED");
        assert_eq!(
            metrics.snapshot(),
            PagedVectorMetricsSnapshot {
                directory_read_calls: 1,
                directory_read_bytes: 17,
                pages_read: 1,
                pages_verified: 1,
                encoded_bytes: 11,
                decoded_bytes: 19,
                compressed_pages: 1,
                checksum_bytes: 30,
                budget_aborts: 1,
                ..PagedVectorMetricsSnapshot::default()
            }
        );
    }
}
