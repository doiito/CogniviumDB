use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{Deadline, MemoryReservation, Result, Retained, StableError};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};

use crate::cache::SharedDecodedRows;
use crate::codec_usage::PayloadCodecUsage;
use crate::model::{ColumnarLimits, PhysicalRow, RowHeader};
use crate::read_memory::ReadMemoryPool;
use crate::source::{
    ByteSource, columnar_source_error, read_source_bytes_governed,
    read_source_bytes_governed_observed,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LazyReadUsage {
    pub point_batch_calls: u64,
    pub point_batch_ids: u64,
    pub point_batch_groups: u64,
    pub metadata_read_calls: u64,
    pub metadata_read_bytes: u64,
    pub payload_materializations: u64,
    pub payload_read_pages: u64,
    pub payload_read_extents: u64,
    pub payload_extent_cache_hits: u64,
    pub payload_read_bytes: u64,
    pub payload_decoded_bytes: u64,
    pub payload_available_bytes: u64,
    pub payload_materialized_bytes: u64,
    pub payload_errors: u64,
    pub payload_codec: PayloadCodecUsage,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LazyReadOperationReceipt {
    pub lazy: LazyReadUsage,
    pub source: ReadOperationReceipt,
}

#[derive(Debug, Clone, Default)]
pub struct LazyReadOperationObserver {
    counters: Arc<LazyReadCounters>,
    source: ReadOperationObserver,
}

impl LazyReadOperationObserver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn receipt(&self) -> LazyReadOperationReceipt {
        LazyReadOperationReceipt {
            lazy: self.counters.usage(),
            source: self.source.receipt(),
        }
    }

    pub fn with_source(source: ReadOperationObserver) -> Self {
        Self {
            counters: Arc::default(),
            source,
        }
    }

    /// Records bytes served from a retained in-memory row instead of a byte
    /// source. This keeps mixed delta/file request receipts complete.
    pub fn record_resident(&self, bytes: usize) {
        self.source.record_resident(bytes);
    }

    pub(crate) fn counters(&self) -> &Arc<LazyReadCounters> {
        &self.counters
    }

    pub(crate) fn source(&self) -> &ReadOperationObserver {
        &self.source
    }
}

#[derive(Debug, Default)]
pub(crate) struct LazyReadCounters {
    point_batch_calls: AtomicU64,
    point_batch_ids: AtomicU64,
    point_batch_groups: AtomicU64,
    metadata_read_calls: AtomicU64,
    metadata_read_bytes: AtomicU64,
    payload_materializations: AtomicU64,
    payload_read_pages: AtomicU64,
    payload_read_extents: AtomicU64,
    payload_extent_cache_hits: AtomicU64,
    payload_read_bytes: AtomicU64,
    payload_decoded_bytes: AtomicU64,
    payload_available_bytes: AtomicU64,
    payload_materialized_bytes: AtomicU64,
    payload_errors: AtomicU64,
    payload_codec: Mutex<PayloadCodecUsage>,
}

#[derive(Debug, Clone)]
pub(crate) struct LazyReadScope {
    counters: Arc<LazyReadCounters>,
    operation: Option<LazyReadOperationObserver>,
}

impl LazyReadScope {
    pub(crate) fn new(
        counters: Arc<LazyReadCounters>,
        operation: Option<LazyReadOperationObserver>,
    ) -> Self {
        Self {
            counters,
            operation,
        }
    }
}

impl LazyReadCounters {
    pub(crate) fn record_point_batch(&self, ids: usize, groups: usize) {
        saturating_add(&self.point_batch_calls, 1);
        saturating_add(&self.point_batch_ids, ids);
        saturating_add(&self.point_batch_groups, groups);
    }

    pub(crate) fn record_metadata(&self, calls: usize, bytes: usize) {
        saturating_add(&self.metadata_read_calls, calls);
        saturating_add(&self.metadata_read_bytes, bytes);
    }

    pub(crate) fn record_payload_available(&self, bytes: usize) {
        saturating_add(&self.payload_available_bytes, bytes);
    }

    fn record_materializations(&self, count: usize) {
        saturating_add(&self.payload_materializations, count);
    }

    fn record_materialized_bytes(&self, bytes: usize) {
        saturating_add(&self.payload_materialized_bytes, bytes);
    }

    fn record_extent(&self, pages: usize, read_bytes: usize, decoded_bytes: usize) {
        saturating_add(&self.payload_read_pages, pages);
        saturating_add(&self.payload_read_extents, 1);
        saturating_add(&self.payload_read_bytes, read_bytes);
        saturating_add(&self.payload_decoded_bytes, decoded_bytes);
    }

    fn record_extent_cache_hit(&self) {
        saturating_add(&self.payload_extent_cache_hits, 1);
    }

    fn record_error(&self) {
        saturating_add(&self.payload_errors, 1);
    }

    pub(crate) fn record_codec(&self, usage: PayloadCodecUsage) {
        self.payload_codec
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .saturating_merge(usage);
    }

    pub(crate) fn usage(&self) -> LazyReadUsage {
        LazyReadUsage {
            point_batch_calls: self.point_batch_calls.load(Ordering::Relaxed),
            point_batch_ids: self.point_batch_ids.load(Ordering::Relaxed),
            point_batch_groups: self.point_batch_groups.load(Ordering::Relaxed),
            metadata_read_calls: self.metadata_read_calls.load(Ordering::Relaxed),
            metadata_read_bytes: self.metadata_read_bytes.load(Ordering::Relaxed),
            payload_materializations: self.payload_materializations.load(Ordering::Relaxed),
            payload_read_pages: self.payload_read_pages.load(Ordering::Relaxed),
            payload_read_extents: self.payload_read_extents.load(Ordering::Relaxed),
            payload_extent_cache_hits: self.payload_extent_cache_hits.load(Ordering::Relaxed),
            payload_read_bytes: self.payload_read_bytes.load(Ordering::Relaxed),
            payload_decoded_bytes: self.payload_decoded_bytes.load(Ordering::Relaxed),
            payload_available_bytes: self.payload_available_bytes.load(Ordering::Relaxed),
            payload_materialized_bytes: self.payload_materialized_bytes.load(Ordering::Relaxed),
            payload_errors: self.payload_errors.load(Ordering::Relaxed),
            payload_codec: *self
                .payload_codec
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        }
    }
}

fn saturating_add(counter: &AtomicU64, value: usize) {
    let value = u64::try_from(value).unwrap_or(u64::MAX);
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[derive(Debug, Clone)]
pub struct LazyPhysicalRow {
    header: RowHeader,
    payload: DeferredPayload,
}

impl LazyPhysicalRow {
    /// Keeps both the shared row and its allocation reservation alive until the
    /// last deferred locator is dropped. Payload is copied only on materialization.
    pub fn retained(row: Arc<Retained<PhysicalRow>>) -> Self {
        Self {
            header: RowHeader {
                resource_id: row.resource_id.clone(),
                commit_seq: row.commit_seq,
                type_url: row.type_url.clone(),
                schema_version: row.schema_version,
                operation: row.operation,
            },
            payload: DeferredPayload::Retained(row),
        }
    }

    pub fn inline(row: PhysicalRow) -> Self {
        let PhysicalRow {
            resource_id,
            commit_seq,
            type_url,
            schema_version,
            operation,
            payload,
        } = row;
        Self {
            header: RowHeader {
                resource_id,
                commit_seq,
                type_url,
                schema_version,
                operation,
            },
            payload: DeferredPayload::Inline(payload),
        }
    }

    pub(crate) fn paged(
        header: RowHeader,
        reader: Arc<PayloadPageReader>,
        range: Range<usize>,
    ) -> Self {
        Self {
            header,
            payload: DeferredPayload::Paged { reader, range },
        }
    }

    pub(crate) fn shared(rows: SharedDecodedRows, index: usize) -> Self {
        let row = &rows[index];
        Self {
            header: RowHeader {
                resource_id: row.resource_id.clone(),
                commit_seq: row.commit_seq,
                type_url: row.type_url.clone(),
                schema_version: row.schema_version,
                operation: row.operation,
            },
            payload: DeferredPayload::Shared { rows, index },
        }
    }

    pub const fn header(&self) -> &RowHeader {
        &self.header
    }

    pub fn materialize(&self) -> Result<PhysicalRow> {
        let payload = self.payload.materialize()?;
        Ok(self.with_payload(payload))
    }

    pub fn payload_len(&self) -> usize {
        match &self.payload {
            DeferredPayload::Inline(bytes) => bytes.len(),
            DeferredPayload::Retained(row) => row.payload.len(),
            DeferredPayload::Shared { rows, index } => rows[*index].payload.len(),
            DeferredPayload::Paged { range, .. } => range.len(),
        }
    }

    pub fn estimated_materialized_bytes(&self) -> Result<usize> {
        std::mem::size_of::<PhysicalRow>()
            .checked_add(self.header.resource_id.as_str().len())
            .and_then(|bytes| bytes.checked_add(self.header.type_url.len()))
            .and_then(|bytes| bytes.checked_add(self.payload_len()))
            .ok_or_else(|| limit("lazy row materialized size overflow"))
    }

    pub fn materialize_batch(rows: Vec<Self>) -> Result<Vec<PhysicalRow>> {
        Self::materialize_optional_batch(rows.into_iter().map(Some).collect(), usize::MAX, None)?
            .into_iter()
            .map(|row| row.ok_or_else(|| corrupt("materialized row batch lost a row")))
            .collect()
    }

    pub fn materialize_optional_batch(
        rows: Vec<Option<Self>>,
        maximum_bytes: usize,
        deadline: Option<Deadline>,
    ) -> Result<Vec<Option<PhysicalRow>>> {
        let estimated = rows.iter().try_fold(0usize, |bytes, row| {
            let row_bytes = row
                .as_ref()
                .map(Self::estimated_materialized_bytes)
                .transpose()?
                .unwrap_or(0);
            bytes
                .checked_add(row_bytes)
                .ok_or_else(|| limit("lazy row batch materialized size overflow"))
        })?;
        if estimated > maximum_bytes {
            return Err(limit("lazy row batch exceeds materialized byte limit"));
        }
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let mut output = Vec::new();
        output
            .try_reserve_exact(rows.len())
            .map_err(|_| limit("lazy row batch allocation exceeds address space"))?;
        output.resize_with(rows.len(), || None);
        let mut paged = BTreeMap::<usize, PagedBatch>::new();
        for (index, row) in rows.into_iter().enumerate() {
            let Some(row) = row else { continue };
            match row.payload {
                DeferredPayload::Inline(bytes) => {
                    output[index] = Some(physical_from_parts(row.header, bytes));
                }
                DeferredPayload::Shared {
                    rows,
                    index: row_index,
                } => {
                    output[index] = Some(physical_from_parts(
                        row.header,
                        rows[row_index].payload.clone(),
                    ));
                }
                DeferredPayload::Retained(shared) => {
                    output[index] = Some(physical_from_parts(row.header, shared.payload.clone()));
                }
                DeferredPayload::Paged { reader, range } => {
                    let key = Arc::as_ptr(&reader) as usize;
                    paged
                        .entry(key)
                        .or_insert_with(|| PagedBatch {
                            reader,
                            rows: Vec::new(),
                        })
                        .rows
                        .push((index, row.header, range));
                }
            }
        }
        for (_, mut batch) in paged {
            if let Some(deadline) = deadline {
                deadline.check()?;
            }
            batch.rows.sort_unstable_by(|left, right| {
                (left.2.start, left.2.end, left.0).cmp(&(right.2.start, right.2.end, right.0))
            });
            let ranges = batch
                .rows
                .iter()
                .map(|(_, _, range)| range.clone())
                .collect::<Vec<_>>();
            let payloads = batch.reader.materialize_many(&ranges, deadline)?;
            for ((index, header, _), payload) in batch.rows.into_iter().zip(payloads) {
                output[index] = Some(physical_from_parts(header, payload));
            }
        }
        Ok(output)
    }

    fn with_payload(&self, payload: Vec<u8>) -> PhysicalRow {
        PhysicalRow {
            resource_id: self.header.resource_id.clone(),
            commit_seq: self.header.commit_seq,
            type_url: self.header.type_url.clone(),
            schema_version: self.header.schema_version,
            operation: self.header.operation,
            payload,
        }
    }
}

#[derive(Debug)]
struct PagedBatch {
    reader: Arc<PayloadPageReader>,
    rows: Vec<(usize, RowHeader, Range<usize>)>,
}

fn physical_from_parts(header: RowHeader, payload: Vec<u8>) -> PhysicalRow {
    PhysicalRow {
        resource_id: header.resource_id,
        commit_seq: header.commit_seq,
        type_url: header.type_url,
        schema_version: header.schema_version,
        operation: header.operation,
        payload,
    }
}

#[derive(Debug, Clone)]
enum DeferredPayload {
    Inline(Vec<u8>),
    Retained(Arc<Retained<PhysicalRow>>),
    Shared {
        rows: SharedDecodedRows,
        index: usize,
    },
    Paged {
        reader: Arc<PayloadPageReader>,
        range: Range<usize>,
    },
}

impl DeferredPayload {
    fn materialize(&self) -> Result<Vec<u8>> {
        match self {
            Self::Inline(bytes) => Ok(bytes.clone()),
            Self::Retained(row) => Ok(row.payload.clone()),
            Self::Shared { rows, index } => Ok(rows[*index].payload.clone()),
            Self::Paged { reader, range } => reader.materialize(range),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PayloadPageReader {
    source: Arc<dyn ByteSource>,
    region_start: u64,
    pages: Arc<crate::page_directory::PageDirectory>,
    limits: ColumnarLimits,
    read: LazyReadScope,
    page_codecs: PageCodecRuntime,
    read_memory: ReadMemoryPool,
    cached: Mutex<Option<CachedExtent>>,
    sparse: crate::cache::WeakAuthorityMetadata,
}

#[derive(Debug)]
struct CachedExtent {
    first_page: usize,
    end_page: usize,
    logical_start: usize,
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

impl CachedExtent {
    fn contains(&self, page: usize) -> bool {
        self.first_page <= page && page < self.end_page
    }
}

impl PayloadPageReader {
    pub(crate) fn new(
        source: Arc<dyn ByteSource>,
        region_start: u64,
        pages: Arc<crate::page_directory::PageDirectory>,
        limits: &ColumnarLimits,
        read: LazyReadScope,
        page_codecs: PageCodecRuntime,
        read_memory: ReadMemoryPool,
    ) -> Arc<Self> {
        Arc::new(Self {
            source,
            region_start,
            pages,
            limits: limits.clone(),
            read,
            page_codecs,
            read_memory,
            cached: Mutex::new(None),
            sparse: Default::default(),
        })
    }

    pub(crate) fn reuse_sparse_payloads(
        reader: &mut Arc<Self>,
        metadata: &crate::cache::SharedAuthorityMetadata,
    ) {
        if let Some(reader) = Arc::get_mut(reader) {
            reader.sparse = Arc::downgrade(metadata);
        }
    }

    fn retained(&self, range: &Range<usize>) -> Option<Vec<u8>> {
        self.sparse.upgrade()?.sparse.as_ref()?.get(range)
    }

    fn materialize(&self, requested: &Range<usize>) -> Result<Vec<u8>> {
        self.record_materializations(1);
        self.record_materialized_bytes(requested.len());
        if requested.len() > self.limits.max_payload_bytes {
            self.record_error();
            return Err(limit("lazy payload exceeds configured maximum"));
        }
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let result = self.materialize_checked(requested);
        if result.is_err() {
            self.record_error();
        }
        result
    }

    fn materialize_many(
        &self,
        requested: &[Range<usize>],
        deadline: Option<Deadline>,
    ) -> Result<Vec<Vec<u8>>> {
        if requested.len() > self.limits.max_lazy_materializations_per_batch {
            self.record_error();
            return Err(limit("lazy payload batch exceeds configured row limit"));
        }
        self.record_materializations(requested.len());
        self.record_materialized_bytes(
            requested
                .iter()
                .fold(0usize, |bytes, range| bytes.saturating_add(range.len())),
        );
        let mut output = Vec::new();
        output
            .try_reserve_exact(requested.len())
            .map_err(|_| limit("lazy payload batch allocation exceeds address space"))?;
        let mut cached = self
            .cached
            .lock()
            .map_err(|_| corrupt("lazy payload extent cache is unavailable"))?;
        for (request_index, range) in requested.iter().enumerate() {
            if let Some(deadline) = deadline {
                deadline.check()?;
            }
            if range.len() > self.limits.max_payload_bytes {
                self.record_error();
                return Err(limit("lazy payload exceeds configured maximum"));
            }
            let result = if range.is_empty() {
                Ok(Vec::new())
            } else if let Some(bytes) = self.retained(range) {
                Ok(bytes)
            } else {
                let (first, end) = self.requested_pages(range)?;
                if !cached.as_ref().is_some_and(|extent| extent.contains(first)) {
                    let mut planned_end = end;
                    for future in &requested[request_index + 1..] {
                        if future.is_empty() {
                            continue;
                        }
                        let (future_first, future_end) = self.requested_pages(future)?;
                        if future_first > planned_end {
                            break;
                        }
                        let candidate_end = planned_end.max(future_end);
                        let physical_bytes = self.pages[candidate_end - 1]
                            .physical_range
                            .end
                            .checked_sub(self.pages[first].physical_range.start)
                            .ok_or_else(|| corrupt("lazy payload extent range is invalid"))?;
                        let decoded_bytes = self.pages[candidate_end - 1]
                            .logical_range
                            .end
                            .checked_sub(self.pages[first].logical_range.start)
                            .ok_or_else(|| corrupt("lazy payload logical extent is invalid"))?;
                        if physical_bytes > self.limits.max_read_extent_bytes
                            || decoded_bytes > self.limits.max_read_extent_bytes
                        {
                            break;
                        }
                        planned_end = candidate_end;
                    }
                    self.load_extent(&mut cached, first, planned_end, deadline)?;
                }
                self.materialize_with_cache(range, &mut cached, deadline)
            };
            match result {
                Ok(payload) => output.push(payload),
                Err(error) => {
                    self.record_error();
                    return Err(error);
                }
            }
        }
        Ok(output)
    }

    fn materialize_checked(&self, requested: &Range<usize>) -> Result<Vec<u8>> {
        if let Some(bytes) = self.retained(requested) {
            return Ok(bytes);
        }
        let mut cached = self
            .cached
            .lock()
            .map_err(|_| corrupt("lazy payload extent cache is unavailable"))?;
        self.materialize_with_cache(requested, &mut cached, None)
    }

    fn materialize_with_cache(
        &self,
        requested: &Range<usize>,
        cached: &mut Option<CachedExtent>,
        deadline: Option<Deadline>,
    ) -> Result<Vec<u8>> {
        let (first, end) = self.requested_pages(requested)?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(requested.len())
            .map_err(|_| limit("lazy payload allocation exceeds address space"))?;
        let mut page_index = first;
        while page_index < end {
            if cached
                .as_ref()
                .is_some_and(|extent| extent.contains(page_index))
            {
                self.record_extent_cache_hit();
            } else {
                self.load_extent(cached, page_index, end, deadline)?;
            }
            let extent = cached
                .as_ref()
                .ok_or_else(|| corrupt("lazy payload extent was not loaded"))?;
            let consume_end = end.min(extent.end_page);
            for index in page_index..consume_end {
                self.copy_page_slice(extent, index, requested, &mut output)?;
            }
            page_index = consume_end;
        }
        if output.len() != requested.len() {
            return Err(corrupt("lazy payload pages do not cover requested bytes"));
        }
        if let Some(metadata) = self.sparse.upgrade()
            && let Some(sparse) = &metadata.sparse
        {
            sparse.remember(requested, &output);
        }
        Ok(output)
    }

    fn requested_pages(&self, requested: &Range<usize>) -> Result<(usize, usize)> {
        let first = self
            .pages
            .partition_point(|page| page.logical_range.end <= requested.start);
        let end = self
            .pages
            .partition_point(|page| page.logical_range.start < requested.end);
        if first >= end || end > self.pages.len() {
            return Err(corrupt("lazy payload pages do not cover requested bytes"));
        }
        Ok((first, end))
    }

    fn load_extent(
        &self,
        cached: &mut Option<CachedExtent>,
        first_page: usize,
        requested_end: usize,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let physical_start = self.pages[first_page].physical_range.start;
        let logical_start = self.pages[first_page].logical_range.start;
        let mut end_page = first_page + 1;
        while end_page < self.pages.len() {
            let candidate_end = self.pages[end_page].physical_range.end;
            let candidate_bytes = candidate_end
                .checked_sub(physical_start)
                .ok_or_else(|| corrupt("lazy payload extent range is invalid"))?;
            let candidate_decoded = self.pages[end_page]
                .logical_range
                .end
                .checked_sub(logical_start)
                .ok_or_else(|| corrupt("lazy payload logical extent range is invalid"))?;
            if candidate_bytes > self.limits.max_read_extent_bytes
                || candidate_decoded > self.limits.max_read_extent_bytes
                || end_page >= requested_end
            {
                break;
            }
            end_page += 1;
        }
        let physical_end = self.pages[end_page - 1].physical_range.end;
        let read_bytes = physical_end
            .checked_sub(physical_start)
            .filter(|bytes| *bytes <= self.limits.max_read_extent_bytes)
            .ok_or_else(|| limit("lazy payload extent exceeds configured maximum"))?;
        let decoded_capacity = self.pages[end_page - 1]
            .logical_range
            .end
            .checked_sub(logical_start)
            .filter(|bytes| *bytes <= self.limits.max_read_extent_bytes)
            .ok_or_else(|| limit("lazy decoded extent exceeds configured maximum"))?;
        let pages = &self.pages[first_page..end_page];
        let (maximum_page_bytes, all_raw) = pages
            .iter()
            .map(|page| {
                (
                    page.logical_range.len(),
                    page.codec_id == crate::payload_codec::PAGE_CODEC_RAW,
                )
            })
            .reduce(|(max, raw), (len, next_raw)| (max.max(len), raw && next_raw))
            .ok_or_else(|| corrupt("lazy payload extent has no pages"))?;
        let source_start = self
            .region_start
            .checked_add(
                u64::try_from(physical_start)
                    .map_err(|_| corrupt("lazy payload extent offset exceeds address space"))?,
            )
            .ok_or_else(|| corrupt("lazy payload extent source offset overflow"))?;
        // The previous single-slot extent cannot serve this request. Release it
        // before admission so replacement does not require two resident extents.
        drop(cached.take());
        let extent_reservation = self.read_memory.reserve_lazy_extent(decoded_capacity)?;
        let _page_decode = self.read_memory.reserve_lazy_decode(maximum_page_bytes)?;
        let mut bytes = match self.read.operation.as_ref() {
            Some(operation) => read_source_bytes_governed_observed(
                self.source.as_ref(),
                source_start,
                read_bytes,
                &self.read_memory,
                operation.source(),
            ),
            None => read_source_bytes_governed(
                self.source.as_ref(),
                source_start,
                read_bytes,
                &self.read_memory,
            ),
        }
        .map_err(columnar_source_error)?;
        // A validated raw page directory covers contiguous bytes in both
        // coordinate systems. Keep all three admissions through validation.
        let transferred = if all_raw {
            bytes.take_for_extent(&extent_reservation)
        } else {
            None
        };
        let input = transferred.as_deref().unwrap_or(&bytes);
        let mut decoded = Vec::new();
        if transferred.is_none() {
            decoded
                .try_reserve_exact(decoded_capacity)
                .map_err(|_| limit("lazy decoded extent exceeds address space"))?;
        }
        let mut decoders = PageCodecDecoderPool::with_runtime(self.page_codecs.clone());
        let mut codec_usage = PayloadCodecUsage::default();
        for page in pages {
            let start = page
                .physical_range
                .start
                .checked_sub(physical_start)
                .ok_or_else(|| corrupt("lazy payload page extent offset is invalid"))?;
            let end = page
                .physical_range
                .end
                .checked_sub(physical_start)
                .ok_or_else(|| corrupt("lazy payload page extent offset is invalid"))?;
            let page_bytes = input
                .get(start..end)
                .ok_or_else(|| corrupt("lazy payload page is outside its extent"))?;
            let page_decoded = crate::payload_codec::decode_checked_accounted(
                page_bytes,
                crate::payload_codec::PageDescriptor {
                    decoded_len: page.logical_range.len(),
                    codec_id: page.codec_id,
                    codec_version: page.codec_version,
                    encoded_crc32: page.encoded_crc32,
                    decoded_crc32: page.decoded_crc32,
                },
                &self.limits,
                &mut decoders,
                &mut codec_usage,
            );
            let page_decoded = match page_decoded {
                Ok(decoded) => decoded,
                Err(error) => {
                    self.record_codec(codec_usage);
                    return Err(error);
                }
            };
            if transferred.is_none() {
                decoded.extend_from_slice(&page_decoded);
            }
        }
        self.record_codec(codec_usage);
        let decoded = transferred.unwrap_or(decoded);
        self.record_extent(end_page - first_page, read_bytes, decoded.len());
        *cached = Some(CachedExtent {
            first_page,
            end_page,
            logical_start,
            bytes: decoded,
            _reservation: extent_reservation,
        });
        Ok(())
    }

    fn record_materializations(&self, count: usize) {
        self.read.counters.record_materializations(count);
        if let Some(operation) = &self.read.operation {
            operation.counters().record_materializations(count);
        }
    }

    fn record_materialized_bytes(&self, bytes: usize) {
        self.read.counters.record_materialized_bytes(bytes);
        if let Some(operation) = &self.read.operation {
            operation.counters().record_materialized_bytes(bytes);
        }
    }

    fn record_extent(&self, pages: usize, read_bytes: usize, decoded_bytes: usize) {
        self.read
            .counters
            .record_extent(pages, read_bytes, decoded_bytes);
        if let Some(operation) = &self.read.operation {
            operation
                .counters()
                .record_extent(pages, read_bytes, decoded_bytes);
        }
    }

    fn record_extent_cache_hit(&self) {
        self.read.counters.record_extent_cache_hit();
        if let Some(operation) = &self.read.operation {
            operation.counters().record_extent_cache_hit();
        }
    }

    fn record_error(&self) {
        self.read.counters.record_error();
        if let Some(operation) = &self.read.operation {
            operation.counters().record_error();
        }
    }

    fn record_codec(&self, usage: PayloadCodecUsage) {
        self.read.counters.record_codec(usage);
        if let Some(operation) = &self.read.operation {
            operation.counters().record_codec(usage);
        }
    }

    fn copy_page_slice(
        &self,
        extent: &CachedExtent,
        page_index: usize,
        requested: &Range<usize>,
        output: &mut Vec<u8>,
    ) -> Result<()> {
        let page = &self.pages[page_index];
        let logical_start = requested.start.max(page.logical_range.start);
        let logical_end = requested.end.min(page.logical_range.end);
        let decoded_start = page
            .logical_range
            .start
            .checked_sub(extent.logical_start)
            .ok_or_else(|| corrupt("lazy payload cached page offset is invalid"))?;
        let within_start = logical_start - page.logical_range.start;
        let within_end = logical_end - page.logical_range.start;
        let start = decoded_start
            .checked_add(within_start)
            .ok_or_else(|| corrupt("lazy payload cached slice overflow"))?;
        let end = decoded_start
            .checked_add(within_end)
            .ok_or_else(|| corrupt("lazy payload cached slice overflow"))?;
        output.extend_from_slice(
            extent
                .bytes
                .get(start..end)
                .ok_or_else(|| corrupt("lazy payload cached slice is invalid"))?,
        );
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_LIMIT", message)
}

#[cfg(test)]
mod extent_tests;
