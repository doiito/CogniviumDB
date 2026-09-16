use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::extent::ExtentReadPlanner;
use crate::format_v2::file::{DecodedPageVisitor, PageReadRoute, V2FileReader, V2ReadReceipt};
use crate::format_v2::page::{PAGE_HEADER_BYTES, PageHeader};
use crate::format_v2::vertices::{
    VertexIdentity, VertexRoot, VertexRoute, decode_data_page, decode_root, lookup_data_page,
    ordinal_fence,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VertexReadBudget {
    pub(crate) maximum_pages: u64,
    pub(crate) maximum_decoded_bytes: u64,
    pub(crate) maximum_records: u64,
}

impl VertexReadBudget {
    fn validate(self) -> Result<Self> {
        if self.maximum_pages == 0 || self.maximum_decoded_bytes == 0 || self.maximum_records == 0 {
            return Err(limit("vertex read budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VertexReadReceipt {
    pub(crate) file: V2ReadReceipt,
    pub(crate) matched_records: u64,
}

pub(crate) trait VertexIdentityVisitor: std::fmt::Debug {
    fn visit(&mut self, identity: &VertexIdentity) -> Result<()>;
}

#[derive(Debug)]
pub(crate) struct VertexRangeReader {
    file: V2FileReader,
    root: VertexRoot,
    codecs: PageCodecRuntime,
    extent_bytes: u32,
}

impl VertexRangeReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: FileSpec,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
        maximum_root_bytes: u32,
    ) -> Result<(Self, V2ReadReceipt)> {
        if spec.kind != FileKind::Vertices {
            return Err(corrupt("vertex range reader requires a vertex file"));
        }
        let file = V2FileReader::open(source, spec)?;
        let (root_bytes, receipt) =
            file.read_root(codecs.clone(), extent_bytes, maximum_root_bytes)?;
        let root = decode_root(
            &root_bytes,
            maximum_root_bytes,
            file.header.layout.root_offset,
        )?;
        if root.vertices != file.header.layout.record_count {
            return Err(corrupt(
                "vertex file record count differs from root vertex total",
            ));
        }
        Ok((
            Self {
                file,
                root,
                codecs,
                extent_bytes,
            },
            receipt,
        ))
    }

    pub(crate) fn root(&self) -> &VertexRoot {
        &self.root
    }

    pub(crate) fn verify_data_pages(&self) -> Result<V2ReadReceipt> {
        let mut visitor = VerifyVertexVisitor;
        let receipt = self.scan(
            VertexReadBudget {
                maximum_pages: (self.root.routes.len() as u64).max(1),
                maximum_decoded_bytes: self.file.header.layout.total_decoded_page_bytes.max(1),
                maximum_records: self.root.vertices.max(1),
            },
            &mut visitor,
        )?;
        Ok(receipt.file)
    }

    pub(crate) fn planned_data_backend_bytes(&self) -> Result<u64> {
        let mut planner = ExtentReadPlanner::new(
            self.file.header.layout.root_offset,
            self.file.header.spec.page_payload_bytes,
            self.extent_bytes,
        )?;
        for route in &self.root.routes {
            planner.read(route.offset, PAGE_HEADER_BYTES)?;
            let payload_bytes = usize::try_from(route.span_bytes)
                .ok()
                .and_then(|bytes| bytes.checked_sub(PAGE_HEADER_BYTES))
                .ok_or_else(|| corrupt("vertex route span is shorter than its header"))?;
            let payload_offset = route
                .offset
                .checked_add(PAGE_HEADER_BYTES as u64)
                .ok_or_else(|| corrupt("vertex route payload offset overflows"))?;
            planner.read(payload_offset, payload_bytes)?;
        }
        Ok(planner.receipt().backend_bytes)
    }

    pub(crate) fn read_identity(
        &self,
        ordinal: u32,
        budget: VertexReadBudget,
    ) -> Result<(VertexIdentity, VertexReadReceipt)> {
        let budget = budget.validate()?;
        let route = self
            .root
            .route(ordinal)
            .ok_or_else(|| not_found("vertex ordinal is outside the root"))?;
        let mut visitor = LookupVisitor {
            route,
            ordinal,
            identity: None,
        };
        let receipt = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &[physical(route)],
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut visitor,
        )?;
        let identity = visitor
            .identity
            .ok_or_else(|| corrupt("vertex lookup page did not return its ordinal"))?;
        Ok((
            identity,
            VertexReadReceipt {
                file: receipt,
                matched_records: 1,
            },
        ))
    }

    pub(crate) fn scan(
        &self,
        budget: VertexReadBudget,
        visitor: &mut dyn VertexIdentityVisitor,
    ) -> Result<VertexReadReceipt> {
        let budget = budget.validate()?;
        if self.root.vertices > budget.maximum_records {
            return Err(limit("vertex scan exceeds record budget"));
        }
        let physical = self
            .root
            .routes
            .iter()
            .copied()
            .map(physical)
            .collect::<Vec<_>>();
        let mut pages = ScanVisitor {
            routes: &self.root.routes,
            next_route: 0,
            visited: 0,
            visitor,
        };
        let receipt = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut pages,
        )?;
        if pages.next_route != self.root.routes.len()
            || pages.visited != self.root.vertices
            || receipt.records != self.root.vertices
        {
            return Err(corrupt("vertex scan differs from root totals"));
        }
        Ok(VertexReadReceipt {
            file: receipt,
            matched_records: pages.visited,
        })
    }

    pub(crate) fn scan_ordinal_range(
        &self,
        first: u32,
        last: u32,
        budget: VertexReadBudget,
        visitor: &mut dyn VertexIdentityVisitor,
    ) -> Result<VertexReadReceipt> {
        let budget = budget.validate()?;
        if first > last || u64::from(last) >= self.root.vertices {
            return Err(not_found("vertex scan range is outside the root"));
        }
        let expected = u64::from(last - first) + 1;
        if expected > budget.maximum_records {
            return Err(limit("vertex range scan exceeds record budget"));
        }
        let start = self
            .root
            .routes
            .partition_point(|route| route.last_ordinal < first);
        let end =
            start + self.root.routes[start..].partition_point(|route| route.first_ordinal <= last);
        let routes = &self.root.routes[start..end];
        let physical = routes.iter().copied().map(physical).collect::<Vec<_>>();
        let mut pages = RangeScanVisitor {
            routes,
            next_route: 0,
            first,
            last,
            visited: 0,
            visitor,
        };
        let receipt = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut pages,
        )?;
        if pages.next_route != routes.len() || pages.visited != expected {
            return Err(corrupt("vertex range scan differs from requested span"));
        }
        Ok(VertexReadReceipt {
            file: receipt,
            matched_records: pages.visited,
        })
    }

    pub(crate) fn read_identities(
        &self,
        ordinals: &[u32],
        budget: VertexReadBudget,
    ) -> Result<(Vec<VertexIdentity>, VertexReadReceipt)> {
        let budget = budget.validate()?;
        if ordinals.len() as u64 > budget.maximum_records
            || ordinals.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(limit(
                "vertex batch ordinals exceed record budget or are not unique sorted",
            ));
        }
        if ordinals.is_empty() {
            return Ok((Vec::new(), VertexReadReceipt::default()));
        }
        let mut selected = Vec::<SelectedVertexRoute>::new();
        for (target, ordinal) in ordinals.iter().copied().enumerate() {
            let route = self
                .root
                .route(ordinal)
                .ok_or_else(|| not_found("vertex batch ordinal is outside the root"))?;
            if let Some(last) = selected.last_mut()
                && last.route.page_id == route.page_id
            {
                last.targets.end = target + 1;
            } else {
                selected.push(SelectedVertexRoute {
                    route,
                    targets: target..target + 1,
                });
            }
        }
        let mut output = Vec::new();
        output
            .try_reserve_exact(ordinals.len())
            .map_err(|_| limit("vertex batch output allocation failed"))?;
        let mut receipt = V2ReadReceipt::default();
        let mut start = 0_usize;
        while start < selected.len() {
            let mut end = start + 1;
            while end < selected.len()
                && selected[end - 1].route.page_id.checked_add(1)
                    == Some(selected[end].route.page_id)
            {
                end += 1;
            }
            let group = &selected[start..end];
            let physical = group
                .iter()
                .map(|selected| physical(selected.route))
                .collect::<Vec<_>>();
            let mut visitor = BatchVisitor {
                selected: group,
                ordinals,
                next_route: 0,
                output: &mut output,
            };
            let remaining_pages = budget
                .maximum_pages
                .checked_sub(receipt.checked_pages)
                .ok_or_else(|| limit("vertex batch page budget underflow"))?;
            let remaining_decoded = budget
                .maximum_decoded_bytes
                .checked_sub(receipt.decoded_page_bytes)
                .ok_or_else(|| limit("vertex batch decoded budget underflow"))?;
            let part = self.file.read_data_routes(
                self.codecs.clone(),
                self.extent_bytes,
                &physical,
                remaining_pages,
                remaining_decoded,
                &mut visitor,
            )?;
            if visitor.next_route != group.len() {
                return Err(corrupt("vertex batch did not consume every selected page"));
            }
            receipt = receipt.checked_add(part)?;
            start = end;
        }
        if output.len() != ordinals.len() {
            return Err(corrupt("vertex batch output count differs from request"));
        }
        Ok((
            output,
            VertexReadReceipt {
                file: receipt,
                matched_records: ordinals.len() as u64,
            },
        ))
    }
}

fn physical(route: VertexRoute) -> PageReadRoute {
    PageReadRoute {
        page_id: route.page_id,
        offset: route.offset,
        span_bytes: route.span_bytes,
    }
}

#[derive(Debug)]
struct LookupVisitor {
    route: VertexRoute,
    ordinal: u32,
    identity: Option<VertexIdentity>,
}

#[derive(Debug)]
struct VerifyVertexVisitor;

impl VertexIdentityVisitor for VerifyVertexVisitor {
    fn visit(&mut self, _identity: &VertexIdentity) -> Result<()> {
        Ok(())
    }
}

impl DecodedPageVisitor for LookupVisitor {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        validate_header_route(header, self.route)?;
        let identity = lookup_data_page(decoded, self.ordinal)?;
        if identity.ordinal != self.ordinal {
            return Err(corrupt("vertex lookup returned another ordinal"));
        }
        self.identity = Some(identity);
        Ok(())
    }
}

#[derive(Debug)]
struct ScanVisitor<'a> {
    routes: &'a [VertexRoute],
    next_route: usize,
    visited: u64,
    visitor: &'a mut dyn VertexIdentityVisitor,
}

#[derive(Debug)]
struct RangeScanVisitor<'a> {
    routes: &'a [VertexRoute],
    next_route: usize,
    first: u32,
    last: u32,
    visited: u64,
    visitor: &'a mut dyn VertexIdentityVisitor,
}

impl DecodedPageVisitor for RangeScanVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .copied()
            .ok_or_else(|| corrupt("vertex range scan received an unexpected page"))?;
        validate_header_route(header, route)?;
        let records = decode_data_page(decoded)?;
        if records.len() != route.record_count as usize
            || records.first().map(|record| record.ordinal) != Some(route.first_ordinal)
            || records.last().map(|record| record.ordinal) != Some(route.last_ordinal)
        {
            return Err(corrupt("vertex range page differs from root route"));
        }
        for record in records
            .iter()
            .filter(|record| (self.first..=self.last).contains(&record.ordinal))
        {
            self.visitor.visit(record)?;
            self.visited = self
                .visited
                .checked_add(1)
                .ok_or_else(|| limit("vertex range matched count overflows"))?;
        }
        self.next_route += 1;
        Ok(())
    }
}

impl DecodedPageVisitor for ScanVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .copied()
            .ok_or_else(|| corrupt("vertex scan received an unexpected page"))?;
        validate_header_route(header, route)?;
        let records = decode_data_page(decoded)?;
        if records.len() != route.record_count as usize
            || records.first().map(|record| record.ordinal) != Some(route.first_ordinal)
            || records.last().map(|record| record.ordinal) != Some(route.last_ordinal)
        {
            return Err(corrupt("vertex decoded page differs from root route"));
        }
        for record in &records {
            self.visitor.visit(record)?;
        }
        self.visited = self
            .visited
            .checked_add(records.len() as u64)
            .ok_or_else(|| limit("vertex scan record count overflow"))?;
        self.next_route += 1;
        Ok(())
    }
}

#[derive(Debug)]
struct SelectedVertexRoute {
    route: VertexRoute,
    targets: std::ops::Range<usize>,
}

#[derive(Debug)]
struct BatchVisitor<'a> {
    selected: &'a [SelectedVertexRoute],
    ordinals: &'a [u32],
    next_route: usize,
    output: &'a mut Vec<VertexIdentity>,
}

impl DecodedPageVisitor for BatchVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let selected = self
            .selected
            .get(self.next_route)
            .ok_or_else(|| corrupt("vertex batch received an unexpected page"))?;
        validate_header_route(header, selected.route)?;
        let records = decode_data_page(decoded)?;
        if records.len() != selected.route.record_count as usize
            || records.first().map(|record| record.ordinal) != Some(selected.route.first_ordinal)
            || records.last().map(|record| record.ordinal) != Some(selected.route.last_ordinal)
        {
            return Err(corrupt("vertex batch page differs from root route"));
        }
        for target in self.ordinals[selected.targets.clone()].iter().copied() {
            let row = target
                .checked_sub(selected.route.first_ordinal)
                .map(|value| value as usize)
                .ok_or_else(|| corrupt("vertex batch target precedes its page"))?;
            let identity = records
                .get(row)
                .filter(|identity| identity.ordinal == target)
                .ok_or_else(|| corrupt("vertex batch target is outside decoded page"))?;
            self.output.push(identity.clone());
        }
        self.next_route += 1;
        Ok(())
    }
}

fn validate_header_route(header: PageHeader, route: VertexRoute) -> Result<()> {
    if header.page_id != route.page_id
        || header.record_count != route.record_count
        || header.first_fence != ordinal_fence(route.first_ordinal)
        || header.last_fence != ordinal_fence(route.last_ordinal)
    {
        return Err(corrupt("vertex page header differs from root route"));
    }
    Ok(())
}

fn not_found(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_VERTEX_NOT_FOUND", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_VERTEX_RANGE", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
