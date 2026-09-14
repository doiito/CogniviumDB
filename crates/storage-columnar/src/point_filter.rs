//! Optional full-key filters: one independently loaded partition per row group.
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Result, StableError, cache::BoundedCache};
use cognivium_membership::{Envelope, Fingerprint};
use cognivium_types::ResourceId;
use std::cell::OnceCell;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::column_codec::{CODEC_MEMBERSHIP, ColumnCodecRegistry};
use crate::model::{ColumnarLimits, PhysicalRow, PointFilterPolicy, V3ColumnLocation};

pub(crate) const COLUMN_ID: u16 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FilterCacheKey {
    pub content: [u8; 32],
    pub partition: [u8; 32],
    pub first_row: usize,
}

pub(crate) type FilterCache = BoundedCache<FilterCacheKey, Vec<u8>>;

/// Couples the full key to its lazy fingerprint. Callers cannot mismatch them.
#[derive(Debug)]
pub struct PointLookup<'a> {
    id: &'a ResourceId,
    fingerprint: OnceCell<Fingerprint>,
}

impl<'a> PointLookup<'a> {
    pub fn new(id: &'a ResourceId) -> Self {
        Self {
            id,
            fingerprint: OnceCell::new(),
        }
    }
    pub const fn id(&self) -> &'a ResourceId {
        self.id
    }
    fn fingerprint(&self) -> Fingerprint {
        *self
            .fingerprint
            .get_or_init(|| Fingerprint::for_key(self.id.as_str().as_bytes()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct PointFilterUsage {
    pub partitions: usize,
    pub encoded_bytes: usize,
    pub probes: u64,
    pub negatives: u64,
    pub bypasses: u64,
    pub read_calls: u64,
    pub read_bytes: u64,
    pub errors: u64,
}

impl PointFilterUsage {
    pub fn accumulate(&mut self, other: Self) {
        self.partitions = self.partitions.saturating_add(other.partitions);
        self.encoded_bytes = self.encoded_bytes.saturating_add(other.encoded_bytes);
        self.probes = self.probes.saturating_add(other.probes);
        self.negatives = self.negatives.saturating_add(other.negatives);
        self.bypasses = self.bypasses.saturating_add(other.bypasses);
        self.read_calls = self.read_calls.saturating_add(other.read_calls);
        self.read_bytes = self.read_bytes.saturating_add(other.read_bytes);
        self.errors = self.errors.saturating_add(other.errors);
    }
}

#[derive(Debug, Default)]
pub(crate) struct FilterReadCounters {
    partitions: usize,
    encoded_bytes: usize,
    probes: AtomicU64,
    negatives: AtomicU64,
    bypasses: AtomicU64,
    read_calls: AtomicU64,
    read_bytes: AtomicU64,
    errors: AtomicU64,
}

impl FilterReadCounters {
    pub(crate) fn for_groups(groups: &[crate::model::GroupMetadata]) -> Self {
        let mut counts = Self::default();
        for group in groups {
            if let crate::model::GroupStorage::V3(layout) = &group.storage
                && layout.membership_digest.is_some()
            {
                counts.partitions += 1;
                counts.encoded_bytes += layout.columns[9].range.len();
            }
        }
        counts
    }

    pub(crate) fn usage(&self) -> PointFilterUsage {
        PointFilterUsage {
            partitions: self.partitions,
            encoded_bytes: self.encoded_bytes,
            probes: self.probes.load(Ordering::Relaxed),
            negatives: self.negatives.load(Ordering::Relaxed),
            bypasses: self.bypasses.load(Ordering::Relaxed),
            read_calls: self.read_calls.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

impl crate::SegmentReader {
    pub fn point_filter_usage(&self) -> PointFilterUsage {
        self.filter_counters.usage()
    }

    pub(super) fn filter_may_contain(
        &self,
        group: &crate::model::GroupMetadata,
        lookup: &PointLookup<'_>,
    ) -> Result<bool> {
        self.filter_may_contain_inner(group, lookup, None)
    }

    pub(super) fn filter_may_contain_observed(
        &self,
        group: &crate::model::GroupMetadata,
        lookup: &PointLookup<'_>,
        observer: &ReadOperationObserver,
    ) -> Result<bool> {
        self.filter_may_contain_inner(group, lookup, Some(observer))
    }

    fn filter_may_contain_inner(
        &self,
        group: &crate::model::GroupMetadata,
        lookup: &PointLookup<'_>,
        observer: Option<&ReadOperationObserver>,
    ) -> Result<bool> {
        if self.limits.point_filter == PointFilterPolicy::Off {
            return Ok(true);
        }
        let crate::model::GroupStorage::V3(layout) = &group.storage else {
            self.filter_counters
                .bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        };
        let Some(digest) = layout.membership_digest else {
            self.filter_counters
                .bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        };
        let location = &layout.columns[9];
        let length = location.range.len();
        if length > self.limits.max_point_filter_bytes {
            self.filter_counters
                .bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        }
        let key = FilterCacheKey {
            content: self.content_digest,
            partition: digest,
            first_row: group.first_row,
        };
        let result = self.decoded_groups.filters.get_or_load(key, length, || {
            let offset = self
                .region_start
                .checked_add(location.range.start as u64)
                .ok_or_else(|| corrupt("filter position overflow"))?;
            let mut bytes = vec![0; length];
            self.filter_counters
                .read_calls
                .fetch_add(1, Ordering::Relaxed);
            match observer {
                Some(observer) => self
                    .source
                    .read_exact_at_observed(offset, &mut bytes, observer),
                None => self.source.read_exact_at(offset, &mut bytes),
            }
            .map_err(|_| corrupt("membership partition read failed"))?;
            self.filter_counters
                .read_bytes
                .fetch_add(length as u64, Ordering::Relaxed);
            if cognivium_common::checksum::hash(&bytes) != location.crc32
                || blake3::hash(&bytes).as_bytes() != &digest
            {
                return Err(corrupt("membership partition changed after validation"));
            }
            Ok(bytes)
        });
        let bytes = match result {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                self.filter_counters
                    .bypasses
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(true);
            }
            Err(error) => {
                self.filter_counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        let Some(filter) = self.codec_registry.filters().view(&bytes)? else {
            self.filter_counters
                .bypasses
                .fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        };
        self.filter_counters.probes.fetch_add(1, Ordering::Relaxed);
        let present = filter.may_contain(lookup.fingerprint())?;
        if !present {
            self.filter_counters
                .negatives
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(present)
    }
}

fn unique_keys(rows: &[PhysicalRow]) -> impl Iterator<Item = &[u8]> {
    rows.iter()
        .enumerate()
        .filter(|(index, row)| *index == 0 || rows[*index - 1].resource_id != row.resource_id)
        .map(|(_, row)| row.resource_id.as_str().as_bytes())
}

pub(crate) fn encode(
    rows: &[PhysicalRow],
    limits: &ColumnarLimits,
    codecs: &ColumnCodecRegistry,
    available: usize,
) -> Result<Option<Vec<u8>>> {
    let PointFilterPolicy::Algorithm { id, version } = limits.point_filter else {
        return Ok(None);
    };
    let algorithm = codecs.filters().algorithm(id, version).ok_or_else(|| {
        StableError::new(
            "INCOMPATIBLE_FORMAT",
            "configured membership algorithm is not registered",
        )
    })?;
    let count = unique_keys(rows).count();
    let length = match algorithm.encoded_len(count) {
        Ok(length) => length,
        Err(error) if error.code == "MEMBERSHIP_LIMIT" => return Ok(None),
        Err(error) => return Err(error),
    };
    let maximum = limits
        .max_point_filter_bytes
        .min(limits.max_column_bytes)
        .min(available);
    if length > maximum {
        return Ok(None);
    }
    let bytes = algorithm.build(&mut unique_keys(rows), count, maximum)?;
    let envelope = Envelope::parse(&bytes)?;
    if envelope.algorithm_id != id
        || envelope.algorithm_version != version
        || bytes.len() != length
        || envelope.key_count != count as u64
        || codecs.filters().view(&bytes)?.is_none()
    {
        return Err(corrupt(
            "membership builder returned an incompatible partition",
        ));
    }
    Ok(Some(bytes))
}

pub(crate) fn verify(
    block: &[u8],
    absolute: usize,
    locations: &[V3ColumnLocation],
    rows: &[PhysicalRow],
    codecs: &ColumnCodecRegistry,
) -> Result<Option<[u8; 32]>> {
    let Some(location) = locations
        .get(9)
        .filter(|column| column.column_id == COLUMN_ID && column.codec_id == CODEC_MEMBERSHIP)
    else {
        return Ok(None);
    };
    let bytes = block
        .get(location.range.start - absolute..location.range.end - absolute)
        .ok_or_else(|| corrupt("membership partition is outside its group"))?;
    if location.logical_bytes != bytes.len() {
        return Err(corrupt("membership logical length is inconsistent"));
    }
    let Some(filter) = codecs.filters().view(bytes)? else {
        return Ok(None);
    };
    let mut count = 0u64;
    for key in unique_keys(rows) {
        if !filter.may_contain(Fingerprint::for_key(key))? {
            return Err(corrupt("membership partition omits an authority key"));
        }
        count += 1;
    }
    if count != filter.envelope().key_count {
        return Err(corrupt("membership key count does not match authority"));
    }
    Ok(Some(*blake3::hash(bytes).as_bytes()))
}

pub(crate) fn verify_headers(
    bytes: &[u8],
    logical_bytes: usize,
    headers: &[crate::model::RowHeader],
    codecs: &ColumnCodecRegistry,
) -> Result<Option<[u8; 32]>> {
    if logical_bytes != bytes.len() {
        return Err(corrupt("membership logical length is inconsistent"));
    }
    let Some(filter) = codecs.filters().view(bytes)? else {
        return Ok(None);
    };
    let mut count = 0u64;
    for (index, row) in headers.iter().enumerate() {
        if index != 0 && headers[index - 1].resource_id == row.resource_id {
            continue;
        }
        if !filter.may_contain(Fingerprint::for_key(row.resource_id.as_str().as_bytes()))? {
            return Err(corrupt("membership partition omits an authority key"));
        }
        count = count.saturating_add(1);
    }
    if count != filter.envelope().key_count {
        return Err(corrupt("membership key count does not match authority"));
    }
    Ok(Some(*blake3::hash(bytes).as_bytes()))
}

pub(crate) fn corrupt(message: &'static str) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}
