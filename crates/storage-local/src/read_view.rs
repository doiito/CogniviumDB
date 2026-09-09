//! A single immutable, validated binding of temporal coverage and file readers.
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::Result;
use cognivium_storage_columnar::{PhysicalRow, SegmentReader};
use cognivium_storage_delta::{DeltaSnapshot, ImmutableRun};
use cognivium_types::{CommitSeq, ResourceId};

use crate::{LocalStorageConfig, corrupt, manifest};

#[derive(Debug)]
pub(crate) struct FileReadView {
    pub manifest: manifest::Manifest,
    pub bases: Vec<Arc<SegmentReader>>,
    pub runs: Vec<Arc<ImmutableRun>>,
}

impl FileReadView {
    pub fn new(
        manifest: manifest::Manifest,
        bases: Vec<Arc<SegmentReader>>,
        runs: Vec<Arc<ImmutableRun>>,
        config: &LocalStorageConfig,
    ) -> Result<Arc<Self>> {
        if manifest != manifest::Manifest::empty() {
            manifest::validate_structure(&manifest, config)?;
        }
        if bases.len() != manifest.bases.len() || runs.len() != manifest.runs.len() {
            return Err(corrupt(
                "file read view does not match its Manifest source count",
            ));
        }
        for (binding, reader) in manifest.bases.iter().zip(&bases) {
            let bound_range = binding
                .min_resource_id
                .as_ref()
                .zip(binding.max_resource_id.as_ref())
                .map(|(minimum, maximum)| (minimum.as_str(), maximum.as_str()));
            if reader.resource_range() != bound_range
                || reader.row_count() as u64 != binding.file.row_count
                || reader.min_commit() != binding.file.min_commit
                || reader.max_commit() != binding.file.max_commit
                || reader.row_count() > 0 && reader.max_commit() > manifest.base_watermark
                // Legacy JSON is verified before transcoding into a reader.
                // Native files also bind the exact opened, verified content.
                || binding.file.file_format != manifest::FileFormat::LegacyJsonV1
                    && (reader.encoded_len() as u64 != binding.file.bytes
                        || reader.file_digest() != &binding.file.digest
                        || reader.file_crc32() != binding.file.crc32)
            {
                return Err(corrupt(
                    "Base reader violates the bound key or commit range",
                ));
            }
        }
        for (binding, run) in manifest.runs.iter().zip(&runs) {
            if run.coverage_start() != binding.coverage_start
                || run.coverage_end() != binding.coverage_end
                || run.level() != binding.level
                || run.row_count() as u64 != binding.file.row_count
                || run.min_commit() != binding.file.min_commit
                || run.max_commit() != binding.file.max_commit
                || run.encoded_len() as u64 != binding.file.bytes
                || run.file_digest() != &binding.file.digest
                || run.file_crc32() != binding.file.crc32
                || run.row_count() > 0
                    && (run.min_commit() < run.coverage_start()
                        || run.max_commit() > run.coverage_end())
            {
                return Err(corrupt("Run reader violates the bound temporal coverage"));
            }
        }
        Ok(Arc::new(Self {
            manifest,
            bases,
            runs,
        }))
    }

    pub fn visible(
        &self,
        delta: &DeltaSnapshot,
        id: &ResourceId,
        snapshot: CommitSeq,
        counters: &PointReadCounters,
    ) -> Result<Option<PhysicalRow>> {
        counters.gets.fetch_add(1, Ordering::Relaxed);
        if let Some(row) = delta.visible(id, snapshot) {
            if row.commit_seq <= self.manifest.durable_delta_watermark {
                return Err(corrupt("memtable version overlaps durable file coverage"));
            }
            counters.delta_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(row.clone()));
        }
        let eligible_end = self
            .runs
            .partition_point(|run| run.coverage_start() <= snapshot);
        counters
            .future_runs_pruned
            .fetch_add((self.runs.len() - eligible_end) as u64, Ordering::Relaxed);
        for run in self.runs[..eligible_end].iter().rev() {
            if run.min_commit() > snapshot {
                counters.future_runs_pruned.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let reader = run.reader();
            if !contains(reader, id) {
                counters.range_runs_pruned.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            counters.runs.fetch_add(1, Ordering::Relaxed);
            if let Some(row) = reader.visible(id, snapshot)? {
                // Coverage is disjoint: a tombstone also shadows every older source.
                return Ok(Some(row));
            }
        }
        let index = self.bases.partition_point(|base| {
            base.resource_range()
                .is_some_and(|(_, maximum)| maximum < id.as_str())
        });
        let Some(base) = self.bases.get(index).filter(|base| contains(base, id)) else {
            return Ok(None);
        };
        counters.bases.fetch_add(1, Ordering::Relaxed);
        base.visible(id, snapshot)
    }
}

fn contains(reader: &SegmentReader, id: &ResourceId) -> bool {
    reader
        .resource_range()
        .is_some_and(|(minimum, maximum)| minimum <= id.as_str() && id.as_str() <= maximum)
}

#[derive(Debug, Default)]
pub(crate) struct PointReadCounters {
    pub gets: AtomicU64,
    pub bases: AtomicU64,
    pub runs: AtomicU64,
    pub delta_hits: AtomicU64,
    pub future_runs_pruned: AtomicU64,
    pub range_runs_pruned: AtomicU64,
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
