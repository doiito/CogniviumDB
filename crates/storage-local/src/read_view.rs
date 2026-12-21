//! A single immutable, validated binding of temporal coverage and file readers.
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Deadline, Result};
use cognivium_storage_columnar::{
    LazyPhysicalRow, LazyReadOperationObserver, PhysicalRow, SegmentReader,
};
use cognivium_storage_delta::{DeltaSnapshot, ImmutableRun};
use cognivium_types::{CommitSeq, ResourceId};

use crate::{LocalStorageConfig, corrupt, manifest};
mod metadata;
mod ownership;
mod point_batch;
pub(crate) use metadata::MetadataOwner;
use point_batch::SourceBatch;

#[derive(Debug)]
pub(crate) struct FileReadView {
    pub types: cognivium_storage_columnar::TypePresence,
    pub manifest: manifest::Manifest,
    pub bases: Vec<Arc<SegmentReader>>,
    pub runs: Vec<Arc<ImmutableRun>>,
    pub range_sources: crate::source_policy::SourceSummary,
    pub coverage: manifest::CoverageMap,
    pub typed_projection_bases: Vec<manifest::TypedProjectionEligibility>,
    pub typed_projection_runs: Vec<manifest::TypedProjectionEligibility>,
    pub(crate) metadata_owner: Option<Arc<MetadataOwner>>,
}

impl FileReadView {
    pub fn new(
        manifest: manifest::Manifest,
        bases: Vec<Arc<SegmentReader>>,
        runs: Vec<Arc<ImmutableRun>>,
        config: &LocalStorageConfig,
    ) -> Result<Arc<Self>> {
        Self::with_previous(manifest, bases, runs, config, None)
    }

    pub fn with_previous(
        manifest: manifest::Manifest,
        bases: Vec<Arc<SegmentReader>>,
        runs: Vec<Arc<ImmutableRun>>,
        config: &LocalStorageConfig,
        previous: Option<&Self>,
    ) -> Result<Arc<Self>> {
        let metadata_owner = previous
            .and_then(|view| view.metadata_owner.as_ref())
            .map(|owner| MetadataOwner::reserve(&manifest, &owner.budget))
            .transpose()?;
        Self::with_metadata_owner(manifest, bases, runs, config, previous, metadata_owner)
    }

    pub(crate) fn with_metadata_owner(
        manifest: manifest::Manifest,
        bases: Vec<Arc<SegmentReader>>,
        runs: Vec<Arc<ImmutableRun>>,
        config: &LocalStorageConfig,
        previous: Option<&Self>,
        metadata_owner: Option<Arc<MetadataOwner>>,
    ) -> Result<Arc<Self>> {
        if manifest != manifest::Manifest::empty() {
            manifest::validate_structure(&manifest, config)?;
        }
        if bases.len() != manifest.bases.len() || runs.len() != manifest.runs.len() {
            return Err(corrupt(
                "file read view does not match its Manifest source count",
            ));
        }
        let coverage = if let Some(old) = previous.filter(|old| {
            old.manifest.base_watermark == manifest.base_watermark
                && old.manifest.range_watermarks == manifest.range_watermarks
        }) {
            old.coverage.clone()
        } else {
            manifest::coverage_map(&manifest, config)?
        };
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
                || reader.row_count() > 0 && reader.max_commit() > coverage.maximum()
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
        ownership::verify(&bases, &runs, &coverage, previous)?;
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
        let range_sources = crate::source_policy::summarize_scoped(&runs, &coverage)?;
        crate::source_policy::enforce(range_sources, config)?;
        let typed_projection_bases = previous
            .filter(|old| old.manifest.bases == manifest.bases)
            .map(|old| old.typed_projection_bases.clone())
            .unwrap_or_else(|| {
                manifest
                    .bases
                    .iter()
                    .zip(&bases)
                    .map(|(binding, reader)| {
                        manifest::typed_projection_eligibility(
                            &binding.file,
                            reader.typed_projection_registry_digest(),
                        )
                    })
                    .collect()
            });
        let typed_projection_runs = previous
            .filter(|old| old.manifest.runs == manifest.runs)
            .map(|old| old.typed_projection_runs.clone())
            .unwrap_or_else(|| {
                manifest
                    .runs
                    .iter()
                    .zip(&runs)
                    .map(|(binding, run)| {
                        manifest::typed_projection_eligibility(
                            &binding.file,
                            run.reader().typed_projection_registry_digest(),
                        )
                    })
                    .collect()
            });
        let mut types = cognivium_storage_columnar::TypePresence::default();
        for reader in bases
            .iter()
            .map(Arc::as_ref)
            .chain(runs.iter().map(|run| run.reader()))
        {
            types.union(reader.type_presence());
        }
        Ok(Arc::new(Self {
            types,
            manifest,
            bases,
            runs,
            range_sources,
            coverage,
            typed_projection_bases,
            typed_projection_runs,
            metadata_owner,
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
        let mut counts = PointSourceCounts::default();
        let result = self.visible_files(id, snapshot, &mut counts);
        // Publish counters once per query, including failed file reads.
        counters.record_sources(counts);
        result
    }

    pub fn visible_lazy_batch(
        &self,
        delta: &DeltaSnapshot,
        ids: &[&ResourceId],
        snapshot: CommitSeq,
        counters: &PointReadCounters,
        deadline: Option<Deadline>,
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<Vec<Option<LazyPhysicalRow>>> {
        let mut counts = PointSourceCounts::default();
        let result = (|| {
            let mut output = Vec::new();
            output
                .try_reserve_exact(ids.len())
                .map_err(|_| crate::limit("point batch output allocation failed"))?;
            output.resize_with(ids.len(), || None);
            let mut routes = Vec::new();
            routes
                .try_reserve_exact(ids.len())
                .map_err(|_| crate::limit("point batch route allocation failed"))?;
            // The snapshot boundary is shared by all IDs. A resident-only batch
            // never needs to examine the run directory.
            let mut eligible_end = None;
            for (index, id) in ids.iter().enumerate() {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                if let Some(row) = delta.visible_shared(id, snapshot) {
                    if row.commit_seq <= self.manifest.durable_delta_watermark {
                        return Err(corrupt("memtable version overlaps durable file coverage"));
                    }
                    counts.delta_hits = counts.delta_hits.saturating_add(1);
                    let retained = LazyPhysicalRow::retained(row);
                    if let Some(operation) = operation {
                        operation.record_resident(retained.estimated_materialized_bytes()?);
                    }
                    output[index] = Some(retained);
                    routes.push(None);
                    continue;
                }
                let watermark = self.coverage.watermark(id);
                let eligible_end = *eligible_end.get_or_insert_with(|| {
                    self.runs
                        .partition_point(|run| run.coverage_start() <= snapshot)
                });
                counts.future_runs = counts
                    .future_runs
                    .saturating_add((self.runs.len() - eligible_end) as u64);
                let covered_end = if snapshot <= watermark {
                    eligible_end
                } else if watermark > self.manifest.base_watermark {
                    self.runs[..eligible_end].partition_point(|run| run.coverage_end() <= watermark)
                } else {
                    0
                };
                counts.checkpoint_runs = counts.checkpoint_runs.saturating_add(covered_end as u64);
                routes.push(Some(PointBatchRoute {
                    watermark,
                    covered_end,
                }));
            }

            let eligible_end = eligible_end.unwrap_or(0);
            let mut candidates = SourceBatch::new(ids);
            for run_index in (0..self.runs.len()).rev() {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                if run_index >= eligible_end {
                    continue;
                }
                let run = &self.runs[run_index];
                candidates.clear();
                for (index, id) in ids.iter().enumerate() {
                    let Some(route) = routes[index] else { continue };
                    if output[index].is_some() || run_index < route.covered_end {
                        continue;
                    }
                    if run.min_commit() > snapshot {
                        counts.future_runs = counts.future_runs.saturating_add(1);
                    } else if !contains(run.reader(), id) {
                        counts.range_runs = counts.range_runs.saturating_add(1);
                    } else {
                        counts.runs = counts.runs.saturating_add(1);
                        candidates.push(index)?;
                    }
                }
                for (index, row) in candidates.read(run.reader(), snapshot, deadline, operation)? {
                    if row.as_ref().is_some_and(|row| {
                        row.header().commit_seq <= routes[index].unwrap().watermark
                    }) {
                        return Err(corrupt("Run winner violates range ownership"));
                    }
                    if row.is_some() {
                        output[index] = row;
                    }
                }
            }

            for base in &self.bases {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                let Some((minimum, maximum)) = base.resource_range() else {
                    continue;
                };
                let start = ids.partition_point(|id| id.as_str() < minimum);
                let end = ids.partition_point(|id| id.as_str() <= maximum);
                candidates.clear();
                for index in start..end {
                    if routes[index].is_some() && output[index].is_none() {
                        counts.bases = counts.bases.saturating_add(1);
                        candidates.push(index)?;
                    }
                }
                for (index, row) in candidates.read(base, snapshot, deadline, operation)? {
                    if row.as_ref().is_some_and(|row| {
                        row.header().commit_seq > routes[index].unwrap().watermark
                    }) {
                        return Err(corrupt("Base winner violates range ownership"));
                    }
                    output[index] = row;
                }
            }
            Ok(output)
        })();
        counters.record_sources(counts);
        result
    }

    fn visible_files(
        &self,
        id: &ResourceId,
        snapshot: CommitSeq,
        counts: &mut PointSourceCounts,
    ) -> Result<Option<PhysicalRow>> {
        let lookup = cognivium_storage_columnar::PointLookup::new(id);
        let watermark = self.coverage.watermark(id);
        let eligible_end = self
            .runs
            .partition_point(|run| run.coverage_start() <= snapshot);
        counts.future_runs = (self.runs.len() - eligible_end) as u64;
        let covered_end = if snapshot <= watermark {
            // Physical ownership proves every remaining Run version is newer
            // than this snapshot, even when its time coverage crosses W.
            eligible_end
        } else if watermark > self.manifest.base_watermark {
            self.runs[..eligible_end].partition_point(|run| run.coverage_end() <= watermark)
        } else {
            0
        };
        counts.checkpoint_runs = covered_end as u64;
        for run in self.runs[covered_end..eligible_end].iter().rev() {
            if run.min_commit() > snapshot {
                counts.future_runs += 1;
                continue;
            }
            let reader = run.reader();
            if !contains(reader, id) {
                counts.range_runs += 1;
                continue;
            }
            counts.runs += 1;
            if let Some(row) = reader.visible_with_lookup(&lookup, snapshot)? {
                if row.commit_seq <= watermark {
                    return Err(corrupt("Run winner violates range ownership"));
                }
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
        counts.bases += 1;
        let row = base.visible_with_lookup(&lookup, snapshot)?;
        if row.as_ref().is_some_and(|row| row.commit_seq > watermark) {
            return Err(corrupt("Base winner violates range ownership"));
        }
        Ok(row)
    }
}

fn contains(reader: &SegmentReader, id: &ResourceId) -> bool {
    reader
        .resource_range()
        .is_some_and(|(minimum, maximum)| minimum <= id.as_str() && id.as_str() <= maximum)
}

impl crate::LocalStorage {
    pub(crate) fn next_file_view(
        &self,
        manifest: manifest::Manifest,
        bases: Vec<Arc<SegmentReader>>,
        runs: Vec<Arc<ImmutableRun>>,
    ) -> Result<Arc<FileReadView>> {
        let previous = self.read_state()?.file_view.clone();
        FileReadView::with_previous(manifest, bases, runs, &self.config, Some(&previous))
    }
}

#[derive(Debug, Default)]
pub(crate) struct PointReadCounters {
    pub gets: AtomicU64,
    pub bases: AtomicU64,
    pub runs: AtomicU64,
    pub delta_hits: AtomicU64,
    pub future_runs_pruned: AtomicU64,
    pub range_runs_pruned: AtomicU64,
    pub checkpoint_runs_pruned: AtomicU64,
    pub batch_requests: AtomicU64,
    pub batch_input_ids: AtomicU64,
    pub batch_unique_ids: AtomicU64,
    pub batch_deduplicated_ids: AtomicU64,
    pub batch_rejections: AtomicU64,
    pub batch_result_materialized_bytes: AtomicU64,
}

#[derive(Default)]
struct PointSourceCounts {
    bases: u64,
    runs: u64,
    future_runs: u64,
    range_runs: u64,
    checkpoint_runs: u64,
    delta_hits: u64,
}

#[derive(Clone, Copy)]
struct PointBatchRoute {
    watermark: CommitSeq,
    covered_end: usize,
}

impl PointReadCounters {
    fn record_sources(&self, counts: PointSourceCounts) {
        for (counter, value) in [
            (&self.bases, counts.bases),
            (&self.runs, counts.runs),
            (&self.delta_hits, counts.delta_hits),
            (&self.future_runs_pruned, counts.future_runs),
            (&self.range_runs_pruned, counts.range_runs),
            (&self.checkpoint_runs_pruned, counts.checkpoint_runs),
        ] {
            if value != 0 {
                counter.fetch_add(value, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn record_batch_start(&self, input: usize) {
        saturating_add(&self.batch_requests, 1);
        saturating_add(&self.gets, input);
        saturating_add(&self.batch_input_ids, input);
    }

    pub(crate) fn record_batch_unique(&self, input: usize, unique: usize) {
        saturating_add(&self.batch_unique_ids, unique);
        saturating_add(&self.batch_deduplicated_ids, input.saturating_sub(unique));
    }

    pub(crate) fn record_batch_rejection(&self) {
        saturating_add(&self.batch_rejections, 1);
    }

    pub(crate) fn record_batch_result_bytes(&self, bytes: usize) {
        saturating_add(&self.batch_result_materialized_bytes, bytes);
    }
}

fn saturating_add(counter: &AtomicU64, value: usize) {
    let value = u64::try_from(value).unwrap_or(u64::MAX);
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod filter_bench;
#[cfg(test)]
mod filter_build_bench;
#[cfg(test)]
mod source_bench;
#[cfg(test)]
mod tests;
