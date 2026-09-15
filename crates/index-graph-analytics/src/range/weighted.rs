use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{DecodedPageVisitor, PageReadRoute, V2FileReader, V2ReadReceipt};
use crate::format_v2::page::PageHeader;
use crate::format_v2::weighted::{
    WeightedLevelRecord, WeightedRoot, WeightedRoute, decode_data_page, decode_root, weighted_fence,
};

const DATA_HEADER_BYTES: u64 = 64;
const RECORD_BYTES: u64 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WeightedReadBudget {
    pub(crate) maximum_pages: u64,
    pub(crate) maximum_decoded_bytes: u64,
    pub(crate) maximum_records: u64,
}

impl WeightedReadBudget {
    fn validate(self) -> Result<Self> {
        if self.maximum_pages == 0 || self.maximum_decoded_bytes == 0 || self.maximum_records == 0 {
            return Err(limit("weighted read budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WeightedRangeReceipt {
    pub(crate) file: V2ReadReceipt,
    pub(crate) adjacency_slices: u64,
    pub(crate) matched_records: u64,
    pub(crate) matched_weight: u64,
}

pub(crate) trait WeightedRecordVisitor: std::fmt::Debug {
    fn visit(&mut self, record: WeightedLevelRecord) -> Result<()>;
}

#[derive(Debug)]
pub(crate) struct WeightedRangeReader {
    file: V2FileReader,
    root: WeightedRoot,
    codecs: PageCodecRuntime,
    extent_bytes: u32,
}

impl WeightedRangeReader {
    pub(crate) fn open_verified(
        source: Arc<dyn ArtifactByteSource>,
        spec: FileSpec,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
        maximum_root_bytes: u32,
    ) -> Result<(Self, V2ReadReceipt)> {
        if spec.kind != FileKind::WeightedLevel {
            return Err(corrupt(
                "weighted range reader requires a weighted level file",
            ));
        }
        let file = V2FileReader::open(source, spec)?;
        let verified = file.verify_all(codecs.clone(), extent_bytes)?;
        let (root_bytes, root_read) =
            file.read_root(codecs.clone(), extent_bytes, maximum_root_bytes)?;
        let root = decode_root(
            &root_bytes,
            maximum_root_bytes,
            file.header.layout.root_offset,
        )?;
        if file.header.layout.record_count != root.records {
            return Err(corrupt("weighted file and root record totals differ"));
        }
        Ok((
            Self {
                file,
                root,
                codecs,
                extent_bytes,
            },
            verified.checked_add(root_read)?,
        ))
    }

    pub(crate) fn root(&self) -> &WeightedRoot {
        &self.root
    }

    pub(crate) fn scan(
        &self,
        budget: WeightedReadBudget,
        visitor: &mut dyn WeightedRecordVisitor,
    ) -> Result<WeightedRangeReceipt> {
        self.scan_routes(&self.root.routes, None, budget, visitor)
    }

    pub(crate) fn scan_vertices(
        &self,
        sorted_ordinals: &[u32],
        budget: WeightedReadBudget,
        visitor: &mut dyn WeightedRecordVisitor,
    ) -> Result<WeightedRangeReceipt> {
        if sorted_ordinals.windows(2).any(|pair| pair[0] >= pair[1])
            || sorted_ordinals
                .iter()
                .any(|ordinal| *ordinal >= self.root.vertices)
        {
            return Err(invalid(
                "weighted sparse ordinals must be unique, increasing and in range",
            ));
        }
        let mut routes = Vec::new();
        routes
            .try_reserve(self.root.routes.len().min(sorted_ordinals.len()))
            .map_err(|_| limit("weighted sparse route allocation failed"))?;
        for route in &self.root.routes {
            let start = sorted_ordinals.partition_point(|source| *source < route.first_source);
            if sorted_ordinals
                .get(start)
                .is_some_and(|source| *source <= route.last_source)
            {
                routes.push(*route);
            }
        }
        self.scan_routes(&routes, Some(sorted_ordinals), budget, visitor)
    }

    fn scan_routes(
        &self,
        routes: &[WeightedRoute],
        sources: Option<&[u32]>,
        budget: WeightedReadBudget,
        visitor: &mut dyn WeightedRecordVisitor,
    ) -> Result<WeightedRangeReceipt> {
        let budget = budget.validate()?;
        let (decoded_bytes, decoded_records) = route_cost(routes)?;
        if routes.len() as u64 > budget.maximum_pages
            || decoded_bytes > budget.maximum_decoded_bytes
            || decoded_records > budget.maximum_records
        {
            return Err(limit("weighted routed read exceeds budget before I/O"));
        }
        let physical = routes
            .iter()
            .map(|route| PageReadRoute {
                page_id: u64::from(route.page_id),
                offset: route.offset,
                span_bytes: route.span_bytes,
            })
            .collect::<Vec<_>>();
        let mut adapter = PageVisitor {
            vertices: self.root.vertices,
            routes,
            next_route: 0,
            sources,
            previous: None,
            visitor,
            adjacency_slices: 0,
            matched_records: 0,
            matched_weight: 0,
            last_matched_source: None,
        };
        let file = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut adapter,
        )?;
        if adapter.next_route != routes.len()
            || file.records != decoded_records
            || file.decoded_page_bytes != decoded_bytes
        {
            return Err(corrupt("weighted routed read summary differs"));
        }
        Ok(WeightedRangeReceipt {
            file,
            adjacency_slices: adapter.adjacency_slices,
            matched_records: adapter.matched_records,
            matched_weight: adapter.matched_weight,
        })
    }
}

#[derive(Debug)]
struct PageVisitor<'a> {
    vertices: u32,
    routes: &'a [WeightedRoute],
    next_route: usize,
    sources: Option<&'a [u32]>,
    previous: Option<WeightedLevelRecord>,
    visitor: &'a mut dyn WeightedRecordVisitor,
    adjacency_slices: u64,
    matched_records: u64,
    matched_weight: u64,
    last_matched_source: Option<u32>,
}

impl DecodedPageVisitor for PageVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("weighted reader received an unplanned page"))?;
        let page = decode_data_page(decoded, self.vertices)?;
        let first = page
            .records
            .first()
            .ok_or_else(|| corrupt("weighted decoded page is empty"))?;
        let last = page
            .records
            .last()
            .ok_or_else(|| corrupt("weighted decoded page is empty"))?;
        if header.page_id != u64::from(route.page_id)
            || header.record_count != route.record_count
            || header.first_fence != weighted_fence(first.source, first.destination)
            || header.last_fence != weighted_fence(last.source, last.destination)
            || page.shape.continues_from_previous != route.continues_from_previous
            || page.shape.continues_to_next != route.continues_to_next
            || page.shape.first_source != route.first_source
            || page.shape.last_source != route.last_source
            || page.shape.first_record_ordinal != route.first_record_ordinal
            || page.shape.weight_sum != route.weight_sum
        {
            return Err(corrupt("weighted data page differs from its root route"));
        }
        for record in page.records {
            if self.previous.is_some_and(|previous| {
                (previous.source, previous.destination) >= (record.source, record.destination)
            }) {
                return Err(corrupt("weighted routed records regress across pages"));
            }
            self.previous = Some(record);
            if self
                .sources
                .is_none_or(|sources| sources.binary_search(&record.source).is_ok())
            {
                self.visitor.visit(record)?;
                self.matched_records = add(self.matched_records, 1)?;
                self.matched_weight = add(self.matched_weight, record.weight)?;
                if self.last_matched_source != Some(record.source) {
                    self.adjacency_slices = add(self.adjacency_slices, 1)?;
                    self.last_matched_source = Some(record.source);
                }
            }
        }
        self.next_route += 1;
        Ok(())
    }
}

fn route_cost(routes: &[WeightedRoute]) -> Result<(u64, u64)> {
    routes
        .iter()
        .try_fold((0_u64, 0_u64), |(bytes, records), route| {
            let page_bytes = u64::from(route.record_count)
                .checked_mul(RECORD_BYTES)
                .and_then(|value| value.checked_add(DATA_HEADER_BYTES))
                .ok_or_else(|| limit("weighted decoded page cost overflow"))?;
            Ok((
                add(bytes, page_bytes)?,
                add(records, u64::from(route.record_count))?,
            ))
        })
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("weighted read metric overflow"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_DISK_GRAPH_ALGORITHM", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_WEIGHTED_LEVEL", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
