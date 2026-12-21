use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

mod budget_cursor;
#[cfg(test)]
mod cursor_test_support;
mod governed_cursor;
#[cfg(feature = "metadata-tail")]
mod metadata_tail;
pub use governed_cursor::{GovernedLazyPhysicalRow, GovernedLazyRowCursor};
#[cfg(test)]
mod combined_bench;
#[cfg(test)]
mod deferred_tests;
#[cfg(test)]
mod directory_tests;
#[cfg(test)]
mod fence_tests;
#[cfg(test)]
mod filter_tests;
mod point;
#[cfg(test)]
mod scan_tests;
mod scan_window;
mod source_open;
mod visible_scan;
pub use budget_cursor::BudgetedLazyRowCursor;

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::cache::{
    DecodedRows, DecodedRowsIntoIter, RowGroupCacheKey, RowGroupCachePool,
    RowGroupCacheRegistration, RowGroupCacheUsage, SharedAuthorityMetadata, SharedDecodedRows,
};
use crate::codec::{decode_authority_headers, decode_group, encode, encode_sorted, parse_source};
use crate::column_codec::ColumnCodecRegistry;
use crate::format_v3;
use crate::lazy::{
    LazyPhysicalRow, LazyReadCounters, LazyReadOperationObserver, LazyReadScope, LazyReadUsage,
    PayloadPageReader,
};
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage, PhysicalRow, RowOperation};
use crate::source::{
    ByteSource, ByteSourceUsage, GovernedSourceBytes, MemoryByteSource, columnar_source_error,
    read_source_bytes_governed, read_source_bytes_governed_observed, validate_source_region,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentIntegrityState {
    FullyVerified,
    DeferredPayload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedSegmentIntegrity {
    pub digest: Digest,
    pub crc32: u32,
    pub row_count: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct SegmentIntegrityUsage {
    pub full_opens: u64,
    pub deferred_opens: u64,
    pub full_verifications: u64,
    pub full_verification_failures: u64,
    pub deferred_open_payload_pages: u64,
    pub deferred_open_payload_bytes: u64,
    pub deferred_open_coalesced_groups: u64,
    pub deferred_open_legacy_groups: u64,
    pub deferred_open_metadata_bytes: u64,
    pub source_schema_summary_available_groups: u64,
    pub source_schema_summary_unavailable_groups: u64,
    pub source_schema_summary_retained_bytes: u64,
}

#[derive(Debug, Default)]
struct SegmentIntegrityCounters {
    full_opens: AtomicU64,
    deferred_opens: AtomicU64,
    full_verifications: AtomicU64,
    full_verification_failures: AtomicU64,
    deferred_open_payload_pages: AtomicU64,
    deferred_open_payload_bytes: AtomicU64,
    deferred_open_coalesced_groups: AtomicU64,
    deferred_open_legacy_groups: AtomicU64,
    deferred_open_metadata_bytes: AtomicU64,
    source_schema_summary_available_groups: AtomicU64,
    source_schema_summary_unavailable_groups: AtomicU64,
    source_schema_summary_retained_bytes: AtomicU64,
}

// Clones share these counters for exactly the lifetime of the reader. Lazy rows
// can outlive every reader, so their counters retain an independent owner.
#[derive(Debug)]
struct ReaderCounters {
    types: crate::TypePresence,
    integrity: SegmentIntegrityCounters,
    filters: crate::point_filter::FilterReadCounters,
    runtime_codec: Mutex<crate::PayloadCodecUsage>,
}

impl ReaderCounters {
    fn new(
        groups: &[GroupMetadata],
        integrity_state: SegmentIntegrityState,
        deferred: format_v3::DeferredParseUsage,
    ) -> Self {
        // No reader can observe these counters until initialization completes.
        let mut integrity = SegmentIntegrityCounters::default();
        let mut filters = crate::point_filter::FilterReadCounters::default();
        let mut types = crate::TypePresence::default();
        for group in groups {
            types.include_group(group);
            filters.include_group(group);
            let count = if group.source_schema_summary.is_available() {
                integrity.source_schema_summary_available_groups.get_mut()
            } else {
                integrity.source_schema_summary_unavailable_groups.get_mut()
            };
            *count = count.wrapping_add(1);
            let retained = integrity.source_schema_summary_retained_bytes.get_mut();
            *retained = retained.wrapping_add(
                u64::try_from(group.source_schema_summary.retained_bytes()).unwrap_or(u64::MAX),
            );
        }
        match integrity_state {
            SegmentIntegrityState::FullyVerified => {
                *integrity.full_opens.get_mut() = 1;
            }
            SegmentIntegrityState::DeferredPayload => {
                *integrity.deferred_opens.get_mut() = 1;
                *integrity.deferred_open_payload_pages.get_mut() = deferred.payload_pages;
                *integrity.deferred_open_payload_bytes.get_mut() = deferred.payload_bytes;
                *integrity.deferred_open_coalesced_groups.get_mut() = deferred.coalesced_groups;
                *integrity.deferred_open_legacy_groups.get_mut() = deferred.legacy_groups;
                *integrity.deferred_open_metadata_bytes.get_mut() = deferred.metadata_bytes;
            }
        }
        Self {
            types,
            integrity,
            filters,
            runtime_codec: Mutex::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SegmentReader {
    pub(crate) source: Arc<dyn ByteSource>,
    pub(crate) region_start: u64,
    region_end: u64,
    pub(crate) limits: ColumnarLimits,
    // The original array and its admission share exactly the same lifetime.
    pub(crate) groups: crate::directory_owner::SharedGroupDirectory,
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    pub(crate) content_digest: [u8; 32],
    file_digest: Digest,
    file_crc32: u32,
    pub(crate) decoded_groups: RowGroupCachePool,
    _cache_registration: Arc<RowGroupCacheRegistration>,
    lazy_counters: Arc<LazyReadCounters>,
    pub(crate) codec_registry: Arc<ColumnCodecRegistry>,
    counters: Arc<ReaderCounters>,
    format_major: u16,
    opened_payload_codec_usage: crate::PayloadCodecUsage,
    integrity_state: SegmentIntegrityState,
}

impl SegmentReader {
    /// Only a whole backing region can represent one physical backup object.
    pub fn physical_backup_input(&self) -> Option<crate::PhysicalBackupInput<'_>> {
        if self.region_start != 0 || self.region_end != self.source.len() {
            return None;
        }
        self.source.physical_backup_input()
    }

    /// Returns the canonical projection-registry proof used by this reader.
    ///
    /// `None` means the runtime has no typed projection capability. The digest
    /// is architecture-independent and can be compared with a Manifest proof
    /// before optional typed extents are read.
    pub fn typed_projection_registry_digest(&self) -> Option<[u8; 32]> {
        let registry = self.codec_registry.typed_projections();
        (!registry.is_empty()).then(|| registry.digest())
    }

    pub fn build(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn build_sorted(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode_sorted(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn open(bytes: Vec<u8>, limits: ColumnarLimits) -> Result<Self> {
        let cache = RowGroupCachePool::from_limits(&limits)?;
        Self::open_with_cache(bytes, limits, cache)
    }

    pub fn open_with_cache(
        bytes: Vec<u8>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        let length = bytes.len() as u64;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
        Self::open_source_region_with_cache(source, 0..length, limits, cache)
    }

    pub fn open_with_codec_registry(
        bytes: Vec<u8>,
        limits: ColumnarLimits,
        codecs: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        let cache = RowGroupCachePool::from_limits(&limits)?;
        let length = bytes.len() as u64;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
        Self::open_source_region_with_cache_and_codecs(source, 0..length, limits, cache, codecs)
    }

    pub fn open_shared_region_with_cache(
        source: Arc<[u8]>,
        region: Range<usize>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        let start = u64::try_from(region.start)
            .map_err(|_| corrupt("columnar segment start exceeds byte address space"))?;
        let end = u64::try_from(region.end)
            .map_err(|_| corrupt("columnar segment end exceeds byte address space"))?;
        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::new(source));
        Self::open_source_region_with_cache(source, start..end, limits, cache)
    }

    pub fn open_source_region_with_cache(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
    ) -> Result<Self> {
        Self::open_source_region_with_cache_and_codecs(
            source,
            region,
            limits,
            cache,
            Arc::new(ColumnCodecRegistry::with_builtins()),
        )
    }

    pub fn open_source_region_with_cache_and_codecs(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
    ) -> Result<Self> {
        validate_source_region(source.as_ref(), &region).map_err(columnar_source_error)?;
        let opened = Self::prepare_source_open(
            source.as_ref(),
            &region,
            &limits,
            codec_registry.as_ref(),
            cache.read_memory(),
            None,
        )?;
        Self::from_source_open(source, region, limits, cache, codec_registry, opened)
    }

    fn source_format_major(
        source: &dyn ByteSource,
        region: &Range<u64>,
        memory: &crate::read_memory::ReadMemoryPool,
    ) -> Result<u16> {
        #[cfg(not(feature = "metadata-tail"))]
        {
            format_v3::source_is_v3(source, region, memory).map(|v3| if v3 { 3 } else { 2 })
        }
        #[cfg(feature = "metadata-tail")]
        {
            validate_source_region(source, region).map_err(columnar_source_error)?;
            if region.end - region.start < 8 {
                return Ok(2);
            }
            let magic = read_source_bytes_governed(source, region.start, 8, memory)
                .map_err(columnar_source_error)?;
            match magic.as_ref() {
                b"CVCLSG03" => Ok(3),
                b"CVCLSG04" => Ok(4),
                _ => Ok(2),
            }
        }
    }

    fn parse_selected_format(
        source: &dyn ByteSource,
        region: Range<u64>,
        limits: &ColumnarLimits,
        codec_registry: &ColumnCodecRegistry,
        memory: &crate::read_memory::ReadMemoryPool,
        major: u16,
    ) -> Result<crate::codec::ParsedSegment> {
        match major {
            3 => format_v3::parse_source(source, region, limits, codec_registry, memory),
            #[cfg(feature = "metadata-tail")]
            4 => crate::metadata_tail::read::parse(
                source,
                region,
                limits,
                codec_registry,
                memory,
                None,
            )
            .map(|(parsed, _)| parsed),
            _ => parse_source(source, region, limits, memory),
        }
    }

    pub fn open_source_region_with_cache_and_codecs_manifest_bound(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
        expected: ExpectedSegmentIntegrity,
    ) -> Result<Self> {
        validate_source_region(source.as_ref(), &region).map_err(columnar_source_error)?;
        let opened = Self::prepare_source_open(
            source.as_ref(),
            &region,
            &limits,
            codec_registry.as_ref(),
            cache.read_memory(),
            Some(&expected),
        )?;
        let full = opened.format_major != 3;
        let reader = Self::from_source_open(source, region, limits, cache, codec_registry, opened)?;
        if full
            && (reader.row_count != expected.row_count
                || reader.file_digest != expected.digest
                || reader.file_crc32 != expected.crc32)
        {
            return Err(corrupt(
                "fully opened segment does not match its manifest proof",
            ));
        }
        Ok(reader)
    }

    #[allow(clippy::too_many_arguments)]
    fn from_parsed(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
        parsed: crate::codec::ParsedSegment,
        format_major: u16,
        integrity_state: SegmentIntegrityState,
        deferred: format_v3::DeferredParseUsage,
    ) -> Result<Self> {
        let cache_registration = cache.register_segment(
            parsed.content_digest,
            parsed.groups.len(),
            parsed.decoded_estimated_bytes,
        )?;
        let counters = Arc::new(ReaderCounters::new(
            &parsed.groups,
            integrity_state,
            deferred,
        ));
        Ok(Self {
            source,
            region_start: region.start,
            region_end: region.end,
            limits,
            groups: crate::directory_owner::SharedGroupDirectory::freeze(parsed.groups)?,
            row_count: parsed.row_count,
            min_commit: parsed.min_commit,
            max_commit: parsed.max_commit,
            content_digest: parsed.content_digest,
            file_digest: parsed.file_digest,
            file_crc32: parsed.file_crc32,
            decoded_groups: cache,
            _cache_registration: cache_registration,
            lazy_counters: Arc::new(LazyReadCounters::default()),
            codec_registry,
            counters,
            format_major,
            opened_payload_codec_usage: parsed.payload_codec_usage,
            integrity_state,
        })
    }

    pub fn type_presence(&self) -> crate::TypePresence {
        self.counters.types
    }

    pub const fn row_count(&self) -> usize {
        self.row_count
    }

    pub const fn min_commit(&self) -> CommitSeq {
        self.min_commit
    }

    pub const fn max_commit(&self) -> CommitSeq {
        self.max_commit
    }

    pub fn resource_range(&self) -> Option<(&str, &str)> {
        Some((
            self.groups
                .first()?
                .min_id()
                .contiguous_str()
                .expect("full minimum fence"),
            self.groups
                .last()?
                .max_id()
                .contiguous_str()
                .expect("full maximum fence"),
        ))
    }

    pub fn cache_usage(&self) -> Result<RowGroupCacheUsage> {
        self.decoded_groups.usage()
    }

    pub fn source_backend(&self) -> &'static str {
        self.source.backend_name()
    }

    pub fn source_usage(&self) -> ByteSourceUsage {
        self.source.usage()
    }

    pub const fn format_major(&self) -> u16 {
        self.format_major
    }

    pub const fn integrity_state(&self) -> SegmentIntegrityState {
        self.integrity_state
    }

    pub(crate) fn filter_counters(&self) -> &crate::point_filter::FilterReadCounters {
        &self.counters.filters
    }

    pub fn integrity_usage(&self) -> SegmentIntegrityUsage {
        let integrity = &self.counters.integrity;
        SegmentIntegrityUsage {
            full_opens: integrity.full_opens.load(Ordering::Relaxed),
            deferred_opens: integrity.deferred_opens.load(Ordering::Relaxed),
            full_verifications: integrity.full_verifications.load(Ordering::Relaxed),
            full_verification_failures: integrity
                .full_verification_failures
                .load(Ordering::Relaxed),
            deferred_open_payload_pages: integrity
                .deferred_open_payload_pages
                .load(Ordering::Relaxed),
            deferred_open_payload_bytes: integrity
                .deferred_open_payload_bytes
                .load(Ordering::Relaxed),
            deferred_open_coalesced_groups: integrity
                .deferred_open_coalesced_groups
                .load(Ordering::Relaxed),
            deferred_open_legacy_groups: integrity
                .deferred_open_legacy_groups
                .load(Ordering::Relaxed),
            deferred_open_metadata_bytes: integrity
                .deferred_open_metadata_bytes
                .load(Ordering::Relaxed),
            source_schema_summary_available_groups: integrity
                .source_schema_summary_available_groups
                .load(Ordering::Relaxed),
            source_schema_summary_unavailable_groups: integrity
                .source_schema_summary_unavailable_groups
                .load(Ordering::Relaxed),
            source_schema_summary_retained_bytes: integrity
                .source_schema_summary_retained_bytes
                .load(Ordering::Relaxed),
        }
    }

    pub fn lazy_usage(&self) -> LazyReadUsage {
        self.lazy_counters.usage()
    }

    pub fn payload_codec_usage(&self) -> crate::PayloadCodecUsage {
        let mut usage = self.opened_payload_codec_usage;
        usage.saturating_merge(
            *self
                .counters
                .runtime_codec
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        usage.saturating_merge(self.lazy_counters.usage().payload_codec);
        usage
    }

    pub const fn max_lazy_materializations_per_batch(&self) -> usize {
        self.limits.max_lazy_materializations_per_batch
    }

    pub fn encoded_len(&self) -> usize {
        usize::try_from(self.region_end - self.region_start)
            .expect("validated segment region length fits usize")
    }

    pub fn file_digest(&self) -> &Digest {
        &self.file_digest
    }

    pub const fn file_crc32(&self) -> u32 {
        self.file_crc32
    }

    pub fn verify(&self) -> Result<()> {
        self.counters
            .integrity
            .full_verifications
            .fetch_add(1, Ordering::Relaxed);
        let region = self.region_start..self.region_end;
        let result = crate::read_scope::with_read_scope(
            self.source.as_ref(),
            self.decoded_groups.read_memory(),
            |view| {
                let major =
                    Self::source_format_major(view, &region, self.decoded_groups.read_memory())?;
                let parsed = Self::parse_selected_format(
                    view,
                    region,
                    &self.limits,
                    self.codec_registry.as_ref(),
                    self.decoded_groups.read_memory(),
                    major,
                )?;
                if parsed.file_digest != self.file_digest || parsed.file_crc32 != self.file_crc32 {
                    return Err(corrupt("columnar segment changed after it was opened"));
                }
                self.record_runtime_payload_codec(parsed.payload_codec_usage);
                Ok(())
            },
        );
        if result.is_err() {
            self.counters
                .integrity
                .full_verification_failures
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        if self.groups.is_empty() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::with_capacity(self.row_count);
        if self.cache_can_hold_all() {
            for group in self.groups.iter() {
                rows.extend(self.decode(group)?.iter().cloned());
            }
        } else {
            self.append_uncached_scan(&mut rows)?;
        }
        Ok(rows)
    }

    /// Reads one derived typed field at physical row ordinals. Callers must
    /// still perform cross-source MVCC winner selection before filtering.
    pub fn read_typed_physical_column(
        &self,
        selection: &crate::TypedColumnSelection,
    ) -> Result<crate::TypedColumnReadResult> {
        crate::typed::read_physical_column(
            self.source.as_ref(),
            self.region_start,
            &self.groups,
            &self.limits,
            self.codec_registry.as_ref(),
            self.decoded_groups.read_memory(),
            selection,
            None,
        )
    }

    /// Evaluates one typed predicate at physical row ordinals. The result is
    /// an MVCC merge input and is not final business visibility.
    pub fn scan_typed_physical_predicate(
        &self,
        request: &crate::TypedPredicateScanRequest,
    ) -> Result<crate::TypedPredicateScanResult> {
        crate::typed::scan_physical_predicate(self, request)
    }

    /// Maps a physical typed predicate scan to ResourceID candidates by
    /// reading only authority metadata for matched or fallback groups.
    ///
    /// Returned IDs can contain multiple MVCC versions and are not final
    /// snapshot visibility. Callers must resolve winners across every source.
    pub fn scan_typed_physical_candidates(
        &self,
        request: &crate::TypedPredicateScanRequest,
    ) -> Result<crate::TypedPhysicalCandidateResult> {
        crate::typed::scan_physical_candidates(self, request)
    }

    pub fn visit_typed_physical_candidates(
        &self,
        request: &crate::TypedPredicateScanRequest,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<()>,
    ) -> Result<crate::TypedPhysicalCandidateReceipt> {
        crate::typed::visit_typed_physical_candidates(self, request, visitor)
    }

    /// Visits candidates strictly after one ResourceID. The visitor may stop
    /// at an ID boundary without forcing later row groups to be read.
    pub fn visit_typed_physical_candidates_after(
        &self,
        request: &crate::TypedPredicateScanRequest,
        after: Option<&cognivium_types::ResourceId>,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<crate::CandidateVisitControl>,
    ) -> Result<crate::TypedPhysicalCandidateRangeReceipt> {
        crate::typed::visit_typed_physical_candidates_after(self, request, after, None, visitor)
    }

    /// Observed variant used by request coordinators which must retain partial
    /// source work even when a candidate visit fails.
    pub fn visit_typed_physical_candidates_after_observed(
        &self,
        request: &crate::TypedPredicateScanRequest,
        after: Option<&cognivium_types::ResourceId>,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<crate::CandidateVisitControl>,
    ) -> Result<crate::TypedPhysicalCandidateRangeReceipt> {
        crate::typed::visit_typed_physical_candidates_after(
            self,
            request,
            after,
            Some(observer),
            visitor,
        )
    }

    pub fn visit_all_physical_resource_ids(
        &self,
        max_candidate_rows: usize,
        deadline: Option<cognivium_common::Deadline>,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<()>,
    ) -> Result<crate::PhysicalIdVisitReceipt> {
        crate::typed::visit_all_physical_resource_ids(self, max_candidate_rows, deadline, visitor)
    }

    /// Streams only authority IDs whose validated source identity is accepted
    /// by the registered typed selection. Returned rows remain fallback
    /// candidates and require cross-source MVCC resolution.
    pub fn visit_schema_physical_resource_ids(
        &self,
        filter: &crate::TypedSourceFilter,
        max_candidate_rows: usize,
        deadline: Option<cognivium_common::Deadline>,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<()>,
    ) -> Result<crate::PhysicalIdVisitReceipt> {
        crate::typed::visit_schema_physical_resource_ids(
            self,
            filter,
            max_candidate_rows,
            deadline,
            visitor,
        )
    }

    pub fn visit_schema_physical_resource_ids_after(
        &self,
        filter: &crate::TypedSourceFilter,
        max_candidate_rows: usize,
        after: Option<&cognivium_types::ResourceId>,
        deadline: Option<cognivium_common::Deadline>,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<crate::CandidateVisitControl>,
    ) -> Result<crate::PhysicalIdRangeVisitReceipt> {
        crate::typed::visit_schema_physical_resource_ids_after(
            self,
            filter,
            max_candidate_rows,
            after,
            deadline,
            None,
            visitor,
        )
    }

    /// Observed fallback visit with failure-safe forwarding to a request
    /// observer.
    pub fn visit_schema_physical_resource_ids_after_observed(
        &self,
        filter: &crate::TypedSourceFilter,
        max_candidate_rows: usize,
        after: Option<&cognivium_types::ResourceId>,
        deadline: Option<cognivium_common::Deadline>,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
        visitor: &mut dyn FnMut(
            &cognivium_types::ResourceId,
            crate::PhysicalCandidateKind,
        ) -> Result<crate::CandidateVisitControl>,
    ) -> Result<crate::PhysicalIdRangeVisitReceipt> {
        crate::typed::visit_schema_physical_resource_ids_after(
            self,
            filter,
            max_candidate_rows,
            after,
            deadline,
            Some(observer),
            visitor,
        )
    }

    pub fn cursor(&self) -> SegmentCursor {
        SegmentCursor {
            reader: self.clone(),
            cache_decoded_groups: None,
            group_index: 0,
            rows: CursorRows::Empty,
            lower_bound: None,
        }
    }

    /// Starts at the first row whose resource ID is not less than `lower`.
    /// The first candidate group may begin with older IDs so all versions at
    /// the boundary remain available to an MVCC merge.
    pub fn cursor_from(&self, lower: &ResourceId) -> SegmentCursor {
        SegmentCursor {
            reader: self.clone(),
            cache_decoded_groups: None,
            group_index: self
                .groups
                .partition_point(|group| group.max_id().cmp_str(lower.as_str()).is_lt()),
            rows: CursorRows::Empty,
            lower_bound: Some(lower.clone()),
        }
    }

    pub fn lazy_cursor(&self) -> LazyRowCursor {
        LazyRowCursor {
            reader: self.clone(),
            group_index: 0,
            rows: Vec::new().into_iter(),
            lower_bound: None,
            operation: None,
        }
    }

    pub fn lazy_cursor_from(&self, lower: &ResourceId) -> LazyRowCursor {
        LazyRowCursor {
            reader: self.clone(),
            group_index: self
                .groups
                .partition_point(|group| group.max_id().cmp_str(lower.as_str()).is_lt()),
            rows: Vec::new().into_iter(),
            lower_bound: Some(lower.clone()),
            operation: None,
        }
    }

    pub fn lazy_cursor_from_observed(
        &self,
        lower: &ResourceId,
        operation: LazyReadOperationObserver,
    ) -> LazyRowCursor {
        LazyRowCursor {
            reader: self.clone(),
            group_index: self
                .groups
                .partition_point(|group| group.max_id().cmp_str(lower.as_str()).is_lt()),
            rows: Vec::new().into_iter(),
            lower_bound: Some(lower.clone()),
            operation: Some(operation),
        }
    }

    pub fn is_unique_put_type_through(&self, type_url: &str, snapshot: CommitSeq) -> bool {
        self.max_commit <= snapshot
            && self.groups.iter().all(|group| {
                group.unique_resource_ids && group.homogeneous_put_type.as_deref() == Some(type_url)
            })
            && self
                .groups
                .windows(2)
                .all(|pair| pair[0].max_id() < pair[1].min_id())
    }

    fn decode(&self, group: &GroupMetadata) -> Result<SharedDecodedRows> {
        self.decoded_groups.get_or_decode(
            self.cache_key(group),
            group.decoded_estimated_bytes,
            || {
                let block = self.block(group)?;
                self.decode_block(group, &block)
            },
        )
    }

    fn decode_after_cache_miss(&self, group: &GroupMetadata) -> Result<SharedDecodedRows> {
        self.decoded_groups.decode_after_miss(
            self.cache_key(group),
            group.decoded_estimated_bytes,
            || {
                let block = self.block(group)?;
                self.decode_block(group, &block)
            },
        )
    }

    fn decode_after_cache_miss_observed(
        &self,
        group: &GroupMetadata,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<SharedDecodedRows> {
        self.decoded_groups.decode_after_miss(
            self.cache_key(group),
            group.decoded_estimated_bytes,
            || {
                let block = self.block_observed(group, observer)?;
                self.decode_block(group, &block)
            },
        )
    }

    fn decode_uncached_rows(&self, group: &GroupMetadata) -> Result<SharedDecodedRows> {
        self.decode_owned_rows(group).map(Arc::new)
    }

    fn decode_owned_rows(&self, group: &GroupMetadata) -> Result<DecodedRows> {
        self.decoded_groups
            .decode_transient(group.decoded_estimated_bytes, || {
                let block = self.block(group)?;
                self.decode_block(group, &block)
            })
    }

    fn decode_uncached_rows_observed(
        &self,
        group: &GroupMetadata,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<SharedDecodedRows> {
        self.decoded_groups
            .decode_transient(group.decoded_estimated_bytes, || {
                let block = self.block_observed(group, observer)?;
                self.decode_block(group, &block)
            })
            .map(Arc::new)
    }

    fn cache_can_hold_all(&self) -> bool {
        self.decoded_groups.registered_set_fits()
    }

    #[inline]
    fn candidate_groups(&self, id: &ResourceId) -> &[GroupMetadata] {
        let groups = self.groups.as_ref();
        if groups.is_empty() {
            return &[];
        }
        let target = id.as_str();
        if groups.len() == 1 {
            return if groups[0].fences.contains(target) {
                groups
            } else {
                &[]
            };
        }
        if groups.len() <= 4 {
            for (start, group) in groups.iter().enumerate() {
                let upper = group.max_id().cmp_str(target);
                if upper.is_lt() {
                    continue;
                }
                if upper.is_gt() {
                    return if group.min_id().cmp_str(target).is_gt() {
                        &[]
                    } else {
                        &groups[start..start + 1]
                    };
                }
                let mut end = start + 1;
                while end < groups.len() && !groups[end].min_id().cmp_str(target).is_gt() {
                    end += 1;
                }
                return &groups[start..end];
            }
            return &[];
        }
        let start = groups.partition_point(|group| group.max_id().cmp_str(target).is_lt());
        let remaining = &groups[start..];
        let Some(first) = remaining.first() else {
            return &[];
        };
        if first.min_id().cmp_str(target).is_gt() {
            return &[];
        }
        // Most points touch one group. Search the tail only when the same ID
        // crosses a boundary; strict (ID, commit) ordering was checked at open.
        let tail = &remaining[1..];
        if tail
            .first()
            .is_none_or(|group| group.min_id().cmp_str(target).is_gt())
        {
            return &remaining[..1];
        }
        let length = tail.partition_point(|group| !group.min_id().cmp_str(target).is_gt());
        &remaining[..length + 1]
    }

    fn cache_key(&self, group: &GroupMetadata) -> RowGroupCacheKey {
        RowGroupCacheKey {
            segment_digest: self.content_digest,
            first_row: group.first_row,
        }
    }

    fn block(&self, group: &GroupMetadata) -> Result<GovernedSourceBytes<'_>> {
        self.block_inner(group.offset, group.length, None)
    }

    fn block_observed(
        &self,
        group: &GroupMetadata,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<GovernedSourceBytes<'_>> {
        self.block_inner(group.offset, group.length, Some(observer))
    }

    fn block_inner(
        &self,
        offset: usize,
        length: usize,
        observer: Option<&cognivium_common::read_observer::ReadOperationObserver>,
    ) -> Result<GovernedSourceBytes<'_>> {
        let start = self
            .region_start
            .checked_add(
                u64::try_from(offset)
                    .map_err(|_| corrupt("row group offset exceeds byte address space"))?,
            )
            .ok_or_else(|| corrupt("row group source offset overflow"))?;
        let end = start
            .checked_add(
                u64::try_from(length)
                    .map_err(|_| corrupt("row group length exceeds byte address space"))?,
            )
            .filter(|end| *end <= self.region_end)
            .ok_or_else(|| corrupt("row group source range is invalid"))?;
        debug_assert_eq!(end - start, length as u64);
        match observer {
            Some(observer) => read_source_bytes_governed_observed(
                self.source.as_ref(),
                start,
                length,
                self.decoded_groups.read_memory(),
                observer,
            ),
            None => read_source_bytes_governed(
                self.source.as_ref(),
                start,
                length,
                self.decoded_groups.read_memory(),
            ),
        }
        .map_err(columnar_source_error)
    }

    fn decode_block(&self, group: &GroupMetadata, block: &[u8]) -> Result<Vec<PhysicalRow>> {
        match &group.storage {
            GroupStorage::V2 => decode_group(
                block,
                &self.limits,
                group.offset,
                group.first_row,
                crate::parse_memory::ParseAdmission::query(self.decoded_groups.read_memory()),
            )
            .map(|parsed| parsed.rows),
            GroupStorage::V3(_) => format_v3::decode_rows(
                block,
                &self.limits,
                self.codec_registry.as_ref(),
                group.offset,
                group.first_row,
                self.decoded_groups.read_memory(),
            )
            .map(|(rows, usage)| {
                self.record_runtime_payload_codec(usage);
                rows
            }),
        }
    }

    fn record_runtime_payload_codec(&self, usage: crate::PayloadCodecUsage) {
        self.counters
            .runtime_codec
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .saturating_merge(usage);
    }

    fn load_authority_metadata(
        &self,
        group: &GroupMetadata,
        layout: &crate::model::V3GroupLayout,
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<SharedAuthorityMetadata> {
        self.load_metadata(group, layout, operation, false)
    }

    fn load_metadata(
        &self,
        group: &GroupMetadata,
        layout: &crate::model::V3GroupLayout,
        operation: Option<&LazyReadOperationObserver>,
        sparse: bool,
    ) -> Result<SharedAuthorityMetadata> {
        let metadata_bytes = format_v3::lazy_authority_metadata_range(layout, &self.limits)?.len();
        let load = || {
            let columns = format_v3::read_lazy_metadata_columns(
                self.source.as_ref(),
                self.region_start,
                layout,
                &self.limits,
                self.decoded_groups.read_memory(),
                operation.map(LazyReadOperationObserver::source),
            )?;
            self.lazy_counters.record_metadata(1, metadata_bytes);
            if let Some(operation) = operation {
                operation.counters().record_metadata(1, metadata_bytes);
            }
            Ok(columns.map(Vec::into_boxed_slice))
        };
        self.decoded_groups.get_or_load_metadata(
            self.cache_key(group),
            metadata_bytes,
            sparse,
            load,
        )
    }

    pub(crate) fn lazy_group(
        &self,
        group: &GroupMetadata,
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<Vec<LazyPhysicalRow>> {
        self.lazy_group_with_payload_memory(group, operation, self.decoded_groups.read_memory())
    }

    pub(super) fn lazy_group_with_payload_memory(
        &self,
        group: &GroupMetadata,
        operation: Option<&LazyReadOperationObserver>,
        payload_memory: &crate::read_memory::ReadMemoryPool,
    ) -> Result<Vec<LazyPhysicalRow>> {
        match &group.storage {
            GroupStorage::V2 => {
                let rows = match operation {
                    Some(operation) => {
                        self.decode_uncached_rows_observed(group, operation.source())?
                    }
                    None => self.decode_uncached_rows(group)?,
                };
                Ok((0..rows.len())
                    .map(|index| LazyPhysicalRow::shared(rows.clone(), index))
                    .collect())
            }
            GroupStorage::V3(layout) => {
                let metadata = self.load_authority_metadata(group, layout, operation)?;
                self.lazy_counters
                    .record_payload_available(layout.payload_logical_bytes);
                if let Some(operation) = operation {
                    operation
                        .counters()
                        .record_payload_available(layout.payload_logical_bytes);
                }
                let refs = metadata.columns().each_ref().map(Box::as_ref);
                let (headers, ranges) = decode_authority_headers(
                    refs,
                    layout.payload_logical_bytes,
                    group.row_count,
                    &self.limits,
                )?;
                let page_reader = PayloadPageReader::new(
                    Arc::clone(&self.source),
                    self.region_start,
                    Arc::clone(&layout.payload_pages),
                    &self.limits,
                    LazyReadScope::new(Arc::clone(&self.lazy_counters), operation.cloned()),
                    self.codec_registry.page_codec_runtime().clone(),
                    payload_memory.clone(),
                );
                Ok(headers
                    .into_iter()
                    .zip(ranges)
                    .map(|(header, range)| {
                        LazyPhysicalRow::paged(header, Arc::clone(&page_reader), range)
                    })
                    .collect())
            }
        }
    }
}

#[derive(Debug)]
pub struct SegmentCursor {
    reader: SegmentReader,
    cache_decoded_groups: Option<bool>,
    group_index: usize,
    rows: CursorRows,
    lower_bound: Option<ResourceId>,
}

#[derive(Debug)]
enum CursorRows {
    Empty,
    Shared {
        rows: SharedDecodedRows,
        index: usize,
    },
    Owned(DecodedRowsIntoIter),
}

impl SegmentCursor {
    pub fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        loop {
            match &mut self.rows {
                CursorRows::Shared { rows, index } => {
                    if let Some(row) = rows.get(*index) {
                        *index += 1;
                        if self
                            .lower_bound
                            .as_ref()
                            .is_some_and(|lower| row.resource_id < *lower)
                        {
                            continue;
                        }
                        self.lower_bound = None;
                        return Ok(Some(row.clone()));
                    }
                }
                CursorRows::Owned(rows) => {
                    if let Some(row) = rows.next() {
                        if self
                            .lower_bound
                            .as_ref()
                            .is_some_and(|lower| row.resource_id < *lower)
                        {
                            continue;
                        }
                        self.lower_bound = None;
                        return Ok(Some(row));
                    }
                }
                CursorRows::Empty => {}
            }
            let Some(group) = self.reader.groups.get(self.group_index) else {
                return Ok(None);
            };
            let cache_decoded_groups = match self.cache_decoded_groups {
                Some(value) => value,
                None => {
                    let value = self.reader.cache_can_hold_all();
                    self.cache_decoded_groups = Some(value);
                    value
                }
            };
            self.rows = if cache_decoded_groups {
                CursorRows::Shared {
                    rows: self.reader.decode(group)?,
                    index: 0,
                }
            } else {
                CursorRows::Owned(self.reader.decode_owned_rows(group)?.into_iter())
            };
            self.group_index += 1;
        }
    }
}

#[derive(Debug)]
pub struct LazyRowCursor {
    reader: SegmentReader,
    group_index: usize,
    rows: std::vec::IntoIter<LazyPhysicalRow>,
    lower_bound: Option<ResourceId>,
    operation: Option<LazyReadOperationObserver>,
}

impl LazyRowCursor {
    pub fn next_row(&mut self) -> Result<Option<LazyPhysicalRow>> {
        loop {
            if let Some(row) = self.rows.next() {
                if self
                    .lower_bound
                    .as_ref()
                    .is_some_and(|lower| row.header().resource_id < *lower)
                {
                    continue;
                }
                self.lower_bound = None;
                return Ok(Some(row));
            }
            let Some(group) = self.reader.groups.get(self.group_index) else {
                return Ok(None);
            };
            self.rows = self
                .reader
                .lazy_group(group, self.operation.as_ref())?
                .into_iter();
            self.group_index += 1;
        }
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}
