use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod deferred_tests;
#[cfg(test)]
mod filter_tests;
mod point;

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::cache::{
    DecodedRowsIntoIter, RowGroupCacheKey, RowGroupCachePool, RowGroupCacheRegistration,
    RowGroupCacheUsage, SharedDecodedRows, into_decoded_rows,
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

#[derive(Debug, Clone)]
pub struct SegmentReader {
    pub(crate) source: Arc<dyn ByteSource>,
    pub(crate) region_start: u64,
    region_end: u64,
    pub(crate) limits: ColumnarLimits,
    pub(crate) groups: Arc<[GroupMetadata]>,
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
    pub(crate) filter_counters: Arc<crate::point_filter::FilterReadCounters>,
    format_major: u16,
    opened_payload_codec_usage: crate::PayloadCodecUsage,
    runtime_payload_codec_usage: Arc<Mutex<crate::PayloadCodecUsage>>,
    integrity_state: SegmentIntegrityState,
    integrity_counters: Arc<SegmentIntegrityCounters>,
}

impl SegmentReader {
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
        let is_v3 = format_v3::source_is_v3(source.as_ref(), &region, cache.read_memory())?;
        let parsed = if is_v3 {
            format_v3::parse_source(
                source.as_ref(),
                region.clone(),
                &limits,
                codec_registry.as_ref(),
                cache.read_memory(),
            )?
        } else {
            parse_source(
                source.as_ref(),
                region.clone(),
                &limits,
                cache.read_memory(),
            )?
        };
        Self::from_parsed(
            source,
            region,
            limits,
            cache,
            codec_registry,
            parsed,
            if is_v3 { 3 } else { 2 },
            SegmentIntegrityState::FullyVerified,
            format_v3::DeferredParseUsage::default(),
        )
    }

    fn open_source_region_with_cache_and_codecs_deferred_v3(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
        expected: ExpectedSegmentIntegrity,
    ) -> Result<Self> {
        let (parsed, deferred) = format_v3::parse_source_deferred(
            source.as_ref(),
            region.clone(),
            &limits,
            codec_registry.as_ref(),
            cache.read_memory(),
            &expected,
        )?;
        Self::from_parsed(
            source,
            region,
            limits,
            cache,
            codec_registry,
            parsed,
            3,
            SegmentIntegrityState::DeferredPayload,
            deferred,
        )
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
        if format_v3::source_is_v3(source.as_ref(), &region, cache.read_memory())? {
            Self::open_source_region_with_cache_and_codecs_deferred_v3(
                source,
                region,
                limits,
                cache,
                codec_registry,
                expected,
            )
        } else {
            let reader = Self::open_source_region_with_cache_and_codecs(
                source,
                region,
                limits,
                cache,
                codec_registry,
            )?;
            if reader.row_count != expected.row_count
                || reader.file_digest != expected.digest
                || reader.file_crc32 != expected.crc32
            {
                return Err(corrupt(
                    "fully opened segment does not match its manifest proof",
                ));
            }
            Ok(reader)
        }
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
        let filter_counters = Arc::new(crate::point_filter::FilterReadCounters::for_groups(
            &parsed.groups,
        ));
        let integrity_counters = Arc::new(SegmentIntegrityCounters::default());
        for group in &parsed.groups {
            if group.source_schema_summary.is_available() {
                integrity_counters
                    .source_schema_summary_available_groups
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                integrity_counters
                    .source_schema_summary_unavailable_groups
                    .fetch_add(1, Ordering::Relaxed);
            }
            integrity_counters
                .source_schema_summary_retained_bytes
                .fetch_add(
                    u64::try_from(group.source_schema_summary.retained_bytes()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
        }
        match integrity_state {
            SegmentIntegrityState::FullyVerified => {
                integrity_counters.full_opens.store(1, Ordering::Relaxed);
            }
            SegmentIntegrityState::DeferredPayload => {
                integrity_counters
                    .deferred_opens
                    .store(1, Ordering::Relaxed);
                integrity_counters
                    .deferred_open_payload_pages
                    .store(deferred.payload_pages, Ordering::Relaxed);
                integrity_counters
                    .deferred_open_payload_bytes
                    .store(deferred.payload_bytes, Ordering::Relaxed);
                integrity_counters
                    .deferred_open_coalesced_groups
                    .store(deferred.coalesced_groups, Ordering::Relaxed);
                integrity_counters
                    .deferred_open_legacy_groups
                    .store(deferred.legacy_groups, Ordering::Relaxed);
                integrity_counters
                    .deferred_open_metadata_bytes
                    .store(deferred.metadata_bytes, Ordering::Relaxed);
            }
        }
        Ok(Self {
            source,
            region_start: region.start,
            region_end: region.end,
            limits,
            groups: Arc::from(parsed.groups),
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
            filter_counters,
            format_major,
            opened_payload_codec_usage: parsed.payload_codec_usage,
            runtime_payload_codec_usage: Arc::new(Mutex::new(crate::PayloadCodecUsage::default())),
            integrity_state,
            integrity_counters,
        })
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
            self.groups.first()?.min_id.as_str(),
            self.groups.last()?.max_id.as_str(),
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

    pub fn integrity_usage(&self) -> SegmentIntegrityUsage {
        SegmentIntegrityUsage {
            full_opens: self.integrity_counters.full_opens.load(Ordering::Relaxed),
            deferred_opens: self
                .integrity_counters
                .deferred_opens
                .load(Ordering::Relaxed),
            full_verifications: self
                .integrity_counters
                .full_verifications
                .load(Ordering::Relaxed),
            full_verification_failures: self
                .integrity_counters
                .full_verification_failures
                .load(Ordering::Relaxed),
            deferred_open_payload_pages: self
                .integrity_counters
                .deferred_open_payload_pages
                .load(Ordering::Relaxed),
            deferred_open_payload_bytes: self
                .integrity_counters
                .deferred_open_payload_bytes
                .load(Ordering::Relaxed),
            deferred_open_coalesced_groups: self
                .integrity_counters
                .deferred_open_coalesced_groups
                .load(Ordering::Relaxed),
            deferred_open_legacy_groups: self
                .integrity_counters
                .deferred_open_legacy_groups
                .load(Ordering::Relaxed),
            deferred_open_metadata_bytes: self
                .integrity_counters
                .deferred_open_metadata_bytes
                .load(Ordering::Relaxed),
            source_schema_summary_available_groups: self
                .integrity_counters
                .source_schema_summary_available_groups
                .load(Ordering::Relaxed),
            source_schema_summary_unavailable_groups: self
                .integrity_counters
                .source_schema_summary_unavailable_groups
                .load(Ordering::Relaxed),
            source_schema_summary_retained_bytes: self
                .integrity_counters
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
                .runtime_payload_codec_usage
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
        self.integrity_counters
            .full_verifications
            .fetch_add(1, Ordering::Relaxed);
        let region = self.region_start..self.region_end;
        let result = (|| {
            let parsed = if format_v3::source_is_v3(
                self.source.as_ref(),
                &region,
                self.decoded_groups.read_memory(),
            )? {
                format_v3::parse_source(
                    self.source.as_ref(),
                    region,
                    &self.limits,
                    self.codec_registry.as_ref(),
                    self.decoded_groups.read_memory(),
                )?
            } else {
                parse_source(
                    self.source.as_ref(),
                    region,
                    &self.limits,
                    self.decoded_groups.read_memory(),
                )?
            };
            if parsed.file_digest != self.file_digest || parsed.file_crc32 != self.file_crc32 {
                return Err(corrupt("columnar segment changed after it was opened"));
            }
            self.record_runtime_payload_codec(parsed.payload_codec_usage);
            Ok(())
        })();
        if result.is_err() {
            self.integrity_counters
                .full_verification_failures
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        let mut rows = Vec::with_capacity(self.row_count);
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self.groups.iter() {
            if cache_decoded_groups {
                rows.extend(self.decode(group)?.iter().cloned());
            } else {
                rows.extend(into_decoded_rows(self.decode_uncached_rows(group)?)?);
            }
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
        crate::typed::scan_physical_predicate(
            self.source.as_ref(),
            self.region_start,
            &self.groups,
            &self.limits,
            self.codec_registry.as_ref(),
            self.decoded_groups.read_memory(),
            request,
            None,
        )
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
                .partition_point(|group| group.max_id.as_str() < lower.as_str()),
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
                .partition_point(|group| group.max_id.as_str() < lower.as_str()),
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
                .partition_point(|group| group.max_id.as_str() < lower.as_str()),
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
                .all(|pair| pair[0].max_id < pair[1].min_id)
    }

    pub fn visible_rows(&self, snapshot: CommitSeq) -> Result<Vec<PhysicalRow>> {
        let mut visible = BTreeMap::<ResourceId, PhysicalRow>::new();
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self
            .groups
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            if cache_decoded_groups {
                for row in self
                    .decode(group)?
                    .iter()
                    .filter(|row| row.commit_seq <= snapshot)
                {
                    visible.insert(row.resource_id.clone(), row.clone());
                }
            } else {
                for row in into_decoded_rows(self.decode_uncached_rows(group)?)? {
                    if row.commit_seq <= snapshot {
                        visible.insert(row.resource_id.clone(), row);
                    }
                }
            }
        }
        Ok(visible.into_values().collect())
    }

    pub fn visible_puts_of_type(
        &self,
        type_url: &str,
        snapshot: CommitSeq,
    ) -> Result<Vec<PhysicalRow>> {
        Ok(self
            .visible_rows(snapshot)?
            .into_iter()
            .filter(|row| row.operation == RowOperation::Put && row.type_url == type_url)
            .collect())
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
    }

    fn cache_can_hold_all(&self) -> bool {
        self.decoded_groups.registered_set_fits()
    }

    fn candidate_groups(&self, id: &ResourceId) -> &[GroupMetadata] {
        let target = id.as_str();
        let start = self
            .groups
            .partition_point(|group| group.max_id.as_str() < target);
        let remaining = &self.groups[start..];
        let length = remaining.partition_point(|group| group.min_id.as_str() <= target);
        &remaining[..length]
    }

    fn cache_key(&self, group: &GroupMetadata) -> RowGroupCacheKey {
        RowGroupCacheKey {
            segment_digest: self.content_digest,
            first_row: group.first_row,
        }
    }

    fn block(&self, group: &GroupMetadata) -> Result<GovernedSourceBytes<'_>> {
        self.block_inner(group, None)
    }

    fn block_observed(
        &self,
        group: &GroupMetadata,
        observer: &cognivium_common::read_observer::ReadOperationObserver,
    ) -> Result<GovernedSourceBytes<'_>> {
        self.block_inner(group, Some(observer))
    }

    fn block_inner(
        &self,
        group: &GroupMetadata,
        observer: Option<&cognivium_common::read_observer::ReadOperationObserver>,
    ) -> Result<GovernedSourceBytes<'_>> {
        let start = self
            .region_start
            .checked_add(
                u64::try_from(group.offset)
                    .map_err(|_| corrupt("row group offset exceeds byte address space"))?,
            )
            .ok_or_else(|| corrupt("row group source offset overflow"))?;
        let end = start
            .checked_add(
                u64::try_from(group.length)
                    .map_err(|_| corrupt("row group length exceeds byte address space"))?,
            )
            .filter(|end| *end <= self.region_end)
            .ok_or_else(|| corrupt("row group source range is invalid"))?;
        debug_assert_eq!(end - start, group.length as u64);
        match observer {
            Some(observer) => read_source_bytes_governed_observed(
                self.source.as_ref(),
                start,
                group.length,
                self.decoded_groups.read_memory(),
                observer,
            ),
            None => read_source_bytes_governed(
                self.source.as_ref(),
                start,
                group.length,
                self.decoded_groups.read_memory(),
            ),
        }
        .map_err(columnar_source_error)
    }

    fn decode_block(&self, group: &GroupMetadata, block: &[u8]) -> Result<Vec<PhysicalRow>> {
        match &group.storage {
            GroupStorage::V2 => decode_group(block, &self.limits, group.offset, group.first_row)
                .map(|(_, rows)| rows),
            GroupStorage::V3(_) => format_v3::decode_group(
                block,
                &self.limits,
                self.codec_registry.as_ref(),
                group.offset,
                group.first_row,
                Some(self.decoded_groups.read_memory()),
            )
            .map(|(_, rows, usage)| {
                self.record_runtime_payload_codec(usage);
                rows
            }),
        }
    }

    fn record_runtime_payload_codec(&self, usage: crate::PayloadCodecUsage) {
        self.runtime_payload_codec_usage
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .saturating_merge(usage);
    }

    pub(crate) fn lazy_group(
        &self,
        group: &GroupMetadata,
        operation: Option<&LazyReadOperationObserver>,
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
                let metadata_bytes = layout.columns[7]
                    .range
                    .end
                    .checked_sub(layout.columns[0].range.start)
                    .ok_or_else(|| corrupt("lazy metadata extent range is invalid"))?;
                let _metadata = self
                    .decoded_groups
                    .read_memory()
                    .reserve_lazy_decode(metadata_bytes)?;
                let columns = format_v3::read_lazy_metadata_columns(
                    self.source.as_ref(),
                    self.region_start,
                    layout,
                    &self.limits,
                    self.decoded_groups.read_memory(),
                    operation.map(LazyReadOperationObserver::source),
                )?;
                self.lazy_counters.record_metadata(1, metadata_bytes);
                self.lazy_counters
                    .record_payload_available(layout.payload_logical_bytes);
                if let Some(operation) = operation {
                    operation.counters().record_metadata(1, metadata_bytes);
                    operation
                        .counters()
                        .record_payload_available(layout.payload_logical_bytes);
                }
                let refs = columns.each_ref().map(Vec::as_slice);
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
                    self.decoded_groups.read_memory().clone(),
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
                CursorRows::Owned(into_decoded_rows(self.reader.decode_uncached_rows(group)?)?)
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
