use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::extent::ExtentReadPlanner;
use crate::format_v2::file::{DecodedPageVisitor, PageReadRoute, V2FileReader, V2ReadReceipt};
use crate::format_v2::page::{PAGE_HEADER_BYTES, PageHeader};
use crate::format_v2::results::memberships::{MembershipRow, decode_membership_page};
use crate::format_v2::results::result_fence;
use crate::format_v2::results::root::{
    ResultFileKind, ResultRoot, ResultRoute, ResultRowKind, decode_root,
};
use crate::format_v2::results::scores::{ScoreRow, decode_score_page};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResultReadBudget {
    pub(crate) maximum_pages: u64,
    pub(crate) maximum_decoded_bytes: u64,
    pub(crate) maximum_decoded_rows: u64,
    pub(crate) maximum_returned_rows: u64,
}

impl ResultReadBudget {
    fn validate(self) -> Result<Self> {
        if self.maximum_pages == 0
            || self.maximum_decoded_bytes == 0
            || self.maximum_decoded_rows == 0
            || self.maximum_returned_rows == 0
        {
            return Err(limit("result read budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ResultReadReceipt {
    pub(crate) file: V2ReadReceipt,
    pub(crate) returned_rows: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ResultWindow<T> {
    pub(crate) rows: Vec<T>,
    pub(crate) next_offset: Option<u64>,
    pub(crate) receipt: ResultReadReceipt,
}

#[derive(Debug)]
pub(crate) struct ResultRangeReader {
    file: V2FileReader,
    root: ResultRoot,
    codecs: PageCodecRuntime,
    extent_bytes: u32,
}

impl ResultRangeReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: FileSpec,
        codecs: PageCodecRuntime,
        extent_bytes: u32,
        maximum_root_bytes: u32,
    ) -> Result<(Self, V2ReadReceipt)> {
        let file_kind = match spec.kind {
            FileKind::Scores => ResultFileKind::Scores,
            FileKind::Memberships => ResultFileKind::Memberships,
            _ => return Err(corrupt("result range reader requires a result file")),
        };
        let file = V2FileReader::open(source, spec)?;
        let (root_bytes, receipt) =
            file.read_root(codecs.clone(), extent_bytes, maximum_root_bytes)?;
        let root = decode_root(
            file_kind,
            &root_bytes,
            maximum_root_bytes,
            file.header.layout.root_offset,
        )?;
        let records = root.routes.iter().try_fold(0_u64, |total, route| {
            total
                .checked_add(u64::from(route.record_count))
                .ok_or_else(|| corrupt("result root record total overflow"))
        })?;
        if records != file.header.layout.record_count {
            return Err(corrupt("result file record count differs from root"));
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

    pub(crate) fn root(&self) -> &ResultRoot {
        &self.root
    }

    pub(crate) fn verify_data_pages(&self) -> Result<V2ReadReceipt> {
        let budget = ResultReadBudget {
            maximum_pages: (self.root.routes.len() as u64).max(1),
            maximum_decoded_bytes: self.file.header.layout.total_decoded_page_bytes.max(1),
            maximum_decoded_rows: self.file.header.layout.record_count.max(1),
            maximum_returned_rows: 1,
        };
        let receipt = match self.root.file {
            ResultFileKind::Scores => {
                let mut visitor = ScoreVisitor {
                    routes: &self.root.routes,
                    next_route: 0,
                    skip: 0,
                    take: 0,
                    rows: Vec::new(),
                    maximum_page_bytes: self.file.header.spec.page_payload_bytes,
                };
                let receipt = self.read_routes(&self.root.routes, budget, &mut visitor)?;
                if visitor.next_route != self.root.routes.len() || !visitor.rows.is_empty() {
                    return Err(corrupt("score semantic scrub did not consume every route"));
                }
                receipt
            }
            ResultFileKind::Memberships => {
                let mut visitor = MembershipVisitor {
                    routes: &self.root.routes,
                    next_route: 0,
                    skip: 0,
                    take: 0,
                    rows: Vec::new(),
                    maximum_page_bytes: self.file.header.spec.page_payload_bytes,
                };
                let receipt = self.read_routes(&self.root.routes, budget, &mut visitor)?;
                if visitor.next_route != self.root.routes.len() || !visitor.rows.is_empty() {
                    return Err(corrupt(
                        "membership semantic scrub did not consume every route",
                    ));
                }
                receipt
            }
        };
        if receipt.checked_pages != self.root.routes.len() as u64
            || receipt.records != self.file.header.layout.record_count
        {
            return Err(corrupt(
                "result semantic scrub differs from root route totals",
            ));
        }
        Ok(receipt)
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
                .ok_or_else(|| corrupt("result route span is shorter than its header"))?;
            let payload_offset = route
                .offset
                .checked_add(PAGE_HEADER_BYTES as u64)
                .ok_or_else(|| corrupt("result route payload offset overflows"))?;
            planner.read(payload_offset, payload_bytes)?;
        }
        Ok(planner.receipt().backend_bytes)
    }

    pub(crate) fn read_scores(
        &self,
        job: &str,
        tenant: &str,
        kind: ResultRowKind,
        offset: u64,
        limit_rows: u64,
        budget: ResultReadBudget,
    ) -> Result<ResultWindow<ScoreRow>> {
        if self.root.file != ResultFileKind::Scores
            || !matches!(kind, ResultRowKind::VertexScore | ResultRowKind::Similarity)
        {
            return Err(corrupt("score query kind differs from result file"));
        }
        let budget = validate_request(limit_rows, budget)?;
        let range = self.root.route_range(job, tenant, kind);
        let selection = select(&self.root.routes[range.clone()], offset, limit_rows, budget)?;
        let Some(selection) = selection else {
            return Ok(empty_window());
        };
        let routes = &self.root.routes[range.start + selection.start..range.start + selection.end];
        let mut visitor = ScoreVisitor {
            routes,
            next_route: 0,
            skip: selection.skip,
            take: selection.take,
            rows: Vec::new(),
            maximum_page_bytes: self.file.header.spec.page_payload_bytes,
        };
        let output_rows = usize::try_from(selection.take)
            .map_err(|_| limit("score result count exceeds address space"))?;
        visitor
            .rows
            .try_reserve_exact(output_rows)
            .map_err(|_| limit("score result allocation failed"))?;
        let file = self.read_routes(routes, budget, &mut visitor)?;
        finish_window(
            visitor.rows,
            visitor.next_route,
            routes.len(),
            selection,
            file,
        )
    }

    pub(crate) fn read_memberships(
        &self,
        job: &str,
        tenant: &str,
        offset: u64,
        limit_rows: u64,
        budget: ResultReadBudget,
    ) -> Result<ResultWindow<MembershipRow>> {
        if self.root.file != ResultFileKind::Memberships {
            return Err(corrupt(
                "membership query requires a membership result file",
            ));
        }
        let budget = validate_request(limit_rows, budget)?;
        let range = self
            .root
            .route_range(job, tenant, ResultRowKind::Membership);
        let selection = select(&self.root.routes[range.clone()], offset, limit_rows, budget)?;
        let Some(selection) = selection else {
            return Ok(empty_window());
        };
        let routes = &self.root.routes[range.start + selection.start..range.start + selection.end];
        let mut visitor = MembershipVisitor {
            routes,
            next_route: 0,
            skip: selection.skip,
            take: selection.take,
            rows: Vec::new(),
            maximum_page_bytes: self.file.header.spec.page_payload_bytes,
        };
        let output_rows = usize::try_from(selection.take)
            .map_err(|_| limit("membership result count exceeds address space"))?;
        visitor
            .rows
            .try_reserve_exact(output_rows)
            .map_err(|_| limit("membership result allocation failed"))?;
        let file = self.read_routes(routes, budget, &mut visitor)?;
        finish_window(
            visitor.rows,
            visitor.next_route,
            routes.len(),
            selection,
            file,
        )
    }

    fn read_routes(
        &self,
        routes: &[ResultRoute],
        budget: ResultReadBudget,
        visitor: &mut dyn DecodedPageVisitor,
    ) -> Result<V2ReadReceipt> {
        let physical = routes
            .iter()
            .map(|route| PageReadRoute {
                page_id: route.page_id,
                offset: route.offset,
                span_bytes: route.span_bytes,
            })
            .collect::<Vec<_>>();
        self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            visitor,
        )
    }
}

#[derive(Debug, Clone, Copy)]
struct Selection {
    start: usize,
    end: usize,
    skip: u64,
    take: u64,
    total: u64,
    decoded: u64,
    next_offset: Option<u64>,
}

fn select(
    routes: &[ResultRoute],
    offset: u64,
    limit_rows: u64,
    budget: ResultReadBudget,
) -> Result<Option<Selection>> {
    let total = routes.iter().try_fold(0_u64, |total, route| {
        total
            .checked_add(u64::from(route.record_count))
            .ok_or_else(|| corrupt("result route total overflow"))
    })?;
    if offset >= total || routes.is_empty() {
        return Ok(None);
    }
    let take = limit_rows.min(total - offset);
    let mut consumed = 0_u64;
    let start = routes
        .iter()
        .position(|route| {
            let end = consumed + u64::from(route.record_count);
            let selected = offset < end;
            if !selected {
                consumed = end;
            }
            selected
        })
        .ok_or_else(|| corrupt("result offset has no covering route"))?;
    let skip = offset - consumed;
    let required = skip
        .checked_add(take)
        .ok_or_else(|| limit("result selection row count overflow"))?;
    let mut decoded = 0_u64;
    let mut end = start;
    while end < routes.len() && decoded < required {
        decoded = decoded
            .checked_add(u64::from(routes[end].record_count))
            .ok_or_else(|| corrupt("result selected row count overflow"))?;
        end += 1;
    }
    if decoded < required {
        return Err(corrupt("result routes end before selected window"));
    }
    let pages = (end - start) as u64;
    if pages > budget.maximum_pages || decoded > budget.maximum_decoded_rows {
        return Err(limit("result selection exceeds page or decoded-row budget"));
    }
    let next = offset
        .checked_add(take)
        .ok_or_else(|| limit("result next offset overflow"))?;
    Ok(Some(Selection {
        start,
        end,
        skip,
        take,
        total,
        decoded,
        next_offset: (next < total).then_some(next),
    }))
}

#[derive(Debug)]
struct ScoreVisitor<'a> {
    routes: &'a [ResultRoute],
    next_route: usize,
    skip: u64,
    take: u64,
    rows: Vec<ScoreRow>,
    maximum_page_bytes: u32,
}

impl DecodedPageVisitor for ScoreVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self.route(header)?;
        let page = decode_score_page(
            decoded,
            route.tenant_first,
            route.tenant_last,
            self.maximum_page_bytes,
        )?;
        if page.route_ordinal != route.logical_route
            || page.continues_from_previous != route.continues_from_previous
            || page.continues_to_next != route.continues_to_next
            || page.job != route.job
            || page.tenant != route.tenant
            || page.rows.len() != route.record_count as usize
            || score_kind(&page.rows[0]) != route.kind
            || score_ordinal(&page.rows[0]) != route.first_row
            || score_ordinal(page.rows.last().expect("score page is non-empty")) != route.last_row
        {
            return Err(corrupt("score data page differs from root route"));
        }
        append_window(&page.rows, &mut self.skip, &mut self.take, &mut self.rows);
        self.next_route += 1;
        Ok(())
    }
}

impl ScoreVisitor<'_> {
    fn route(&self, header: PageHeader) -> Result<&ResultRoute> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("score reader received an unexpected page"))?;
        validate_header(header, route)?;
        Ok(route)
    }
}

#[derive(Debug)]
struct MembershipVisitor<'a> {
    routes: &'a [ResultRoute],
    next_route: usize,
    skip: u64,
    take: u64,
    rows: Vec<MembershipRow>,
    maximum_page_bytes: u32,
}

impl DecodedPageVisitor for MembershipVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("membership reader received an unexpected page"))?;
        validate_header(header, route)?;
        let page = decode_membership_page(
            decoded,
            route.tenant_first,
            route.tenant_last,
            self.maximum_page_bytes,
        )?;
        if page.route_ordinal != route.logical_route
            || page.continues_from_previous != route.continues_from_previous
            || page.continues_to_next != route.continues_to_next
            || page.job != route.job
            || page.tenant != route.tenant
            || page.rows.len() != route.record_count as usize
            || page.rows[0].ordinal != route.first_row
            || page
                .rows
                .last()
                .expect("membership page is non-empty")
                .ordinal
                != route.last_row
        {
            return Err(corrupt("membership data page differs from root route"));
        }
        append_window(&page.rows, &mut self.skip, &mut self.take, &mut self.rows);
        self.next_route += 1;
        Ok(())
    }
}

fn validate_header(header: PageHeader, route: &ResultRoute) -> Result<()> {
    if header.page_id != route.page_id
        || header.record_count != route.record_count
        || header.first_fence != result_fence(route.logical_route, route.first_row)
        || header.last_fence != result_fence(route.logical_route, route.last_row)
    {
        return Err(corrupt("result page header differs from root route"));
    }
    Ok(())
}

fn append_window<T: Clone>(page: &[T], skip: &mut u64, take: &mut u64, output: &mut Vec<T>) {
    let page_len = page.len() as u64;
    let skipped = (*skip).min(page_len);
    *skip -= skipped;
    let available = page_len - skipped;
    let selected = (*take).min(available);
    let start = skipped as usize;
    let end = start + selected as usize;
    output.extend_from_slice(&page[start..end]);
    *take -= selected;
}

fn score_kind(row: &ScoreRow) -> ResultRowKind {
    match row {
        ScoreRow::Vertex { .. } => ResultRowKind::VertexScore,
        ScoreRow::Similarity { .. } => ResultRowKind::Similarity,
    }
}

fn score_ordinal(row: &ScoreRow) -> u32 {
    match row {
        ScoreRow::Vertex { ordinal, .. } => *ordinal,
        ScoreRow::Similarity { pair_ordinal, .. } => *pair_ordinal,
    }
}

fn finish_window<T>(
    rows: Vec<T>,
    visited: usize,
    expected_pages: usize,
    selection: Selection,
    file: V2ReadReceipt,
) -> Result<ResultWindow<T>> {
    if visited != expected_pages
        || rows.len() as u64 != selection.take
        || file.records != selection.decoded
        || file.records > selection.total
    {
        return Err(corrupt("result window differs from selected routes"));
    }
    Ok(ResultWindow {
        receipt: ResultReadReceipt {
            file,
            returned_rows: rows.len() as u64,
        },
        rows,
        next_offset: selection.next_offset,
    })
}

fn empty_window<T>() -> ResultWindow<T> {
    ResultWindow {
        rows: Vec::new(),
        next_offset: None,
        receipt: ResultReadReceipt::default(),
    }
}

fn validate_request(limit_rows: u64, budget: ResultReadBudget) -> Result<ResultReadBudget> {
    let budget = budget.validate()?;
    if limit_rows == 0 || limit_rows > budget.maximum_returned_rows {
        return Err(limit("result limit is zero or exceeds returned-row budget"));
    }
    Ok(budget)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_RESULT_RANGE", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
