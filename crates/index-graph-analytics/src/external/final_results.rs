use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::chunk::SpillRun;
use super::record::{RecordKind, RunRecord};
use super::run::{RunReader, RunSpec, RunSummary};
use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{
    DecodedPage, DecodedPageSource, DecodedPageSourceFactory, PagePlacement, V2FileEmitter,
};
use crate::format_v2::page::PageKind;
use crate::format_v2::results::memberships::{
    MembershipPage, MembershipRow, encode_membership_page,
};
use crate::format_v2::results::result_fence;
use crate::format_v2::results::root::{
    ResultFileKind, ResultRoot, ResultRoute, ResultRowKind, encode_root,
};
use crate::format_v2::results::scores::{ScorePage, ScoreRow, encode_score_page};
use crate::paged::PagedAnalyticsConfig;

#[allow(dead_code)]
pub(crate) fn create_score_emitter(
    run: Option<&SpillRun>,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
) -> Result<V2FileEmitter> {
    create_emitter(
        open_input(run, workspace)?,
        ResultFileKind::Scores,
        vertices,
        config,
        run_spec,
        codecs,
    )
}

#[allow(dead_code)]
pub(crate) fn create_membership_emitter(
    run: Option<&SpillRun>,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
) -> Result<V2FileEmitter> {
    create_emitter(
        open_input(run, workspace)?,
        ResultFileKind::Memberships,
        vertices,
        config,
        run_spec,
        codecs,
    )
}

#[allow(dead_code)]
fn open_input(
    run: Option<&SpillRun>,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
) -> Result<Option<RunInput>> {
    let Some(run) = run else {
        return Ok(None);
    };
    let artifact = workspace.open_scratch(run.artifact.id)?;
    if artifact.digest != run.artifact.digest || artifact.bytes != run.artifact.bytes {
        return Err(corrupt("result staging run identity changed"));
    }
    Ok(Some(RunInput {
        source: artifact.source,
        summary: run.summary.clone(),
    }))
}

fn create_emitter(
    input: Option<RunInput>,
    file: ResultFileKind,
    vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
) -> Result<V2FileEmitter> {
    if vertices > u64::from(u32::MAX) || (vertices == 0 && input.is_some()) {
        return Err(corrupt(
            "result vertex fence or staging presence is invalid",
        ));
    }
    let expected_records = input.as_ref().map_or(0, |value| value.summary.records);
    if expected_records > config.analytics.max_result_rows {
        return Err(limit("result staging rows exceed configured maximum"));
    }
    let spec = FileSpec {
        kind: match file {
            ResultFileKind::Scores => FileKind::Scores,
            ResultFileKind::Memberships => FileKind::Memberships,
        },
        page_payload_bytes: config.analytics.page_bytes,
        default_codec: config.analytics.codec.key(),
        snapshot: run_spec.snapshot.0,
        config_digest: run_spec.config_digest,
    };
    let factory = ResultPageFactory {
        input,
        file,
        run_spec,
        vertices,
        expected_records,
        maximum_root_bytes: config.layout.maximum_root_bytes,
    };
    let emitter = V2FileEmitter::new(spec, Box::new(factory), codecs)?;
    if emitter.plan().header.layout.record_count != expected_records {
        return Err(contract("result file plan differs from staging run count"));
    }
    Ok(emitter)
}

#[derive(Debug, Clone)]
struct RunInput {
    source: Arc<dyn ArtifactByteSource>,
    summary: RunSummary,
}

#[derive(Debug)]
struct ResultPageFactory {
    input: Option<RunInput>,
    file: ResultFileKind,
    run_spec: RunSpec,
    vertices: u64,
    expected_records: u64,
    maximum_root_bytes: u32,
}

impl DecodedPageSourceFactory for ResultPageFactory {
    fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
        let reader = self
            .input
            .as_ref()
            .map(|input| RunReader::open(input.source.clone(), self.run_spec, &input.summary))
            .transpose()?;
        Ok(Box::new(ResultPageSource {
            reader,
            file: self.file,
            page_bytes: self.run_spec.page_payload_bytes,
            maximum_root_bytes: self.maximum_root_bytes,
            vertices: self.vertices,
            expected_records: self.expected_records,
            seen_records: 0,
            prior_record: None,
            pending: None,
            previous_page_key: None,
            pending_page: None,
            routes: Vec::new(),
            root_bytes: 48,
            data_exhausted: false,
            root: None,
            root_cursor: 0,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResultKey {
    job: String,
    tenant: String,
    kind: ResultRowKind,
    tenant_first: u32,
    tenant_last: u32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ResultValue {
    Score(ScoreRow),
    Membership(MembershipRow),
}

#[derive(Debug, Clone, PartialEq)]
struct ParsedResult {
    key: ResultKey,
    ordinal: u32,
    logical_route: u64,
    value: ResultValue,
}

#[derive(Debug, Clone)]
struct PriorRecord {
    key: ResultKey,
    ordinal: u32,
    logical_route: u64,
}

#[derive(Debug, Clone)]
struct PendingPage {
    key: ResultKey,
    first_row: u32,
    last_row: u32,
    logical_route: u64,
    continues_from_previous: bool,
    continues_to_next: bool,
    records: u32,
}

#[derive(Debug)]
struct ResultPageSource {
    reader: Option<RunReader>,
    file: ResultFileKind,
    page_bytes: u32,
    maximum_root_bytes: u32,
    vertices: u64,
    expected_records: u64,
    seen_records: u64,
    prior_record: Option<PriorRecord>,
    pending: Option<ParsedResult>,
    previous_page_key: Option<ResultKey>,
    pending_page: Option<PendingPage>,
    routes: Vec<ResultRoute>,
    root_bytes: usize,
    data_exhausted: bool,
    root: Option<Vec<u8>>,
    root_cursor: usize,
}

impl DecodedPageSource for ResultPageSource {
    fn next_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.pending_page.is_some() {
            return Err(contract("result page placement callback was skipped"));
        }
        if self.data_exhausted {
            return self.next_root_page();
        }
        let first = match self.pending.take() {
            Some(value) => Some(value),
            None => self.next_result()?,
        };
        let Some(first) = first else {
            self.data_exhausted = true;
            return self.next_root_page();
        };
        let key = first.key.clone();
        let logical_route = first.logical_route;
        let first_row = first.ordinal;
        let capacity = page_capacity(self.file, &key, self.page_bytes)?;
        let continues_from_previous = self.previous_page_key.as_ref() == Some(&key);
        let mut rows = Vec::new();
        rows.try_reserve_exact(capacity.min(4_096))
            .map_err(|_| limit("result data page allocation failed"))?;
        rows.push(first);
        let continues_to_next = loop {
            let Some(candidate) = self.next_result()? else {
                self.data_exhausted = true;
                break false;
            };
            if candidate.key != key {
                self.pending = Some(candidate);
                break false;
            }
            if rows.len() == capacity {
                self.pending = Some(candidate);
                break true;
            }
            rows.push(candidate);
        };
        let last_row = rows.last().expect("result page is non-empty").ordinal;
        let record_count = to_u32(rows.len())?;
        let payload = match self.file {
            ResultFileKind::Scores => {
                let values = rows
                    .iter()
                    .map(|row| match row.value {
                        ResultValue::Score(value) => Ok(value),
                        ResultValue::Membership(_) => {
                            Err(corrupt("membership row reached score page"))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                encode_score_page(
                    &ScorePage {
                        route_ordinal: logical_route,
                        continues_from_previous,
                        continues_to_next,
                        job: key.job.clone(),
                        tenant: key.tenant.clone(),
                        rows: values,
                    },
                    key.tenant_first,
                    key.tenant_last,
                    self.page_bytes,
                )?
            }
            ResultFileKind::Memberships => {
                let values = rows
                    .iter()
                    .map(|row| match row.value {
                        ResultValue::Membership(value) => Ok(value),
                        ResultValue::Score(_) => Err(corrupt("score row reached membership page")),
                    })
                    .collect::<Result<Vec<_>>>()?;
                encode_membership_page(
                    &MembershipPage {
                        route_ordinal: logical_route,
                        continues_from_previous,
                        continues_to_next,
                        job: key.job.clone(),
                        tenant: key.tenant.clone(),
                        rows: values,
                    },
                    key.tenant_first,
                    key.tenant_last,
                    self.page_bytes,
                )?
            }
        };
        self.pending_page = Some(PendingPage {
            key: key.clone(),
            first_row,
            last_row,
            logical_route,
            continues_from_previous,
            continues_to_next,
            records: record_count,
        });
        self.previous_page_key = Some(key);
        Ok(Some(DecodedPage {
            kind: PageKind::Data,
            record_count,
            first_fence: result_fence(logical_route, first_row),
            last_fence: result_fence(logical_route, last_row),
            payload,
        }))
    }

    fn record_placement(&mut self, page: &DecodedPage, placement: PagePlacement) -> Result<()> {
        if page.kind != PageKind::Data {
            return Ok(());
        }
        let pending = self
            .pending_page
            .take()
            .ok_or_else(|| contract("result data placement has no pending page"))?;
        if page.record_count != pending.records
            || page.first_fence != result_fence(pending.logical_route, pending.first_row)
            || page.last_fence != result_fence(pending.logical_route, pending.last_row)
        {
            return Err(contract("result page changed before placement"));
        }
        let projected = checked_add(
            self.root_bytes,
            root_entry_bytes(&pending.key.job, &pending.key.tenant)?,
        )?;
        if projected > self.maximum_root_bytes as usize {
            return Err(limit("result routes exceed maximum root bytes"));
        }
        self.routes
            .try_reserve(1)
            .map_err(|_| limit("result route allocation failed"))?;
        self.routes.push(ResultRoute {
            kind: pending.key.kind,
            continues_from_previous: pending.continues_from_previous,
            continues_to_next: pending.continues_to_next,
            job: pending.key.job,
            tenant: pending.key.tenant,
            first_row: pending.first_row,
            last_row: pending.last_row,
            logical_route: pending.logical_route,
            page_id: placement.page_id,
            offset: placement.offset,
            span_bytes: u32::try_from(placement.span_bytes)
                .map_err(|_| limit("result physical page span exceeds u32"))?,
            record_count: pending.records,
            tenant_first: pending.key.tenant_first,
            tenant_last: pending.key.tenant_last,
        });
        self.root_bytes = projected;
        Ok(())
    }
}

impl ResultPageSource {
    fn next_result(&mut self) -> Result<Option<ParsedResult>> {
        let Some(reader) = self.reader.as_mut() else {
            return Ok(None);
        };
        let Some(record) = reader.next_record()? else {
            if self.seen_records != self.expected_records {
                return Err(corrupt("result staging run ended before expected count"));
            }
            return Ok(None);
        };
        let mut parsed = parse_record(&record, self.file, self.vertices)?;
        let (logical_route, expected_ordinal) = match &self.prior_record {
            None => (0, initial_ordinal(&parsed.key)),
            Some(prior) if prior.key == parsed.key => (
                prior.logical_route,
                prior
                    .ordinal
                    .checked_add(1)
                    .ok_or_else(|| corrupt("result row ordinal overflow"))?,
            ),
            Some(prior) => (
                prior
                    .logical_route
                    .checked_add(1)
                    .ok_or_else(|| corrupt("result logical route overflow"))?,
                initial_ordinal(&parsed.key),
            ),
        };
        if parsed.ordinal != expected_ordinal {
            return Err(corrupt("result staging row ordinal has a gap"));
        }
        parsed.logical_route = logical_route;
        self.prior_record = Some(PriorRecord {
            key: parsed.key.clone(),
            ordinal: parsed.ordinal,
            logical_route,
        });
        self.seen_records = self
            .seen_records
            .checked_add(1)
            .filter(|seen| *seen <= self.expected_records)
            .ok_or_else(|| limit("result staging row count exceeds declaration"))?;
        Ok(Some(parsed))
    }

    fn next_root_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.pending_page.is_some() || self.pending.is_some() {
            return Err(contract(
                "result root started before data placement completed",
            ));
        }
        if self.root.is_none() {
            if self.seen_records != self.expected_records {
                return Err(corrupt("result root record total differs"));
            }
            self.root = Some(encode_root(
                &ResultRoot {
                    file: self.file,
                    vertices: self.vertices,
                    routes: self.routes.clone(),
                },
                self.maximum_root_bytes,
            )?);
        }
        let root = self.root.as_ref().expect("result root initialized");
        if self.root_cursor == root.len() {
            return Ok(None);
        }
        let end = self
            .root_cursor
            .checked_add(self.page_bytes as usize)
            .ok_or_else(|| limit("result root page cursor overflow"))?
            .min(root.len());
        let payload = root[self.root_cursor..end].to_vec();
        self.root_cursor = end;
        Ok(Some(DecodedPage {
            kind: PageKind::Root,
            record_count: 0,
            first_fence: [0; 32],
            last_fence: [0; 32],
            payload,
        }))
    }
}

fn parse_record(record: &RunRecord, file: ResultFileKind, vertices: u64) -> Result<ParsedResult> {
    let expected_kind = match file {
        ResultFileKind::Scores => RecordKind::ScoreResult,
        ResultFileKind::Memberships => RecordKind::MembershipResult,
    };
    if record.kind() != expected_kind {
        return Err(corrupt("result staging run contains another record kind"));
    }
    let key = record.key_fields()?;
    let [job, tenant, raw_kind, raw_ordinal] = key.as_slice() else {
        return Err(corrupt("result staging key field count differs"));
    };
    if job.is_empty() || tenant.is_empty() || raw_kind.len() != 1 {
        return Err(corrupt("result staging key is empty or malformed"));
    }
    let kind = match (file, raw_kind[0]) {
        (ResultFileKind::Scores, 1) => ResultRowKind::VertexScore,
        (ResultFileKind::Scores, 2) => ResultRowKind::Similarity,
        (ResultFileKind::Memberships, 1) => ResultRowKind::Membership,
        _ => return Err(corrupt("result staging row kind is unknown")),
    };
    let ordinal = read_be_u32(raw_ordinal)?;
    let values = record.value_fields()?;
    let (tenant_first, tenant_last, value) = match (kind, values.as_slice()) {
        (ResultRowKind::VertexScore, [first, last, score]) => (
            read_be_u32(first)?,
            read_be_u32(last)?,
            ResultValue::Score(ScoreRow::Vertex {
                ordinal,
                value: read_score(score)?,
            }),
        ),
        (ResultRowKind::Similarity, [first, last, left, right, score]) => (
            read_be_u32(first)?,
            read_be_u32(last)?,
            ResultValue::Score(ScoreRow::Similarity {
                pair_ordinal: ordinal,
                left: read_be_u32(left)?,
                right: read_be_u32(right)?,
                value: read_score(score)?,
            }),
        ),
        (ResultRowKind::Membership, [first, last, community]) => (
            read_be_u32(first)?,
            read_be_u32(last)?,
            ResultValue::Membership(MembershipRow {
                ordinal,
                community: read_be_u32(community)?,
            }),
        ),
        _ => return Err(corrupt("result staging value field count differs")),
    };
    if tenant_first > tenant_last || u64::from(tenant_last) >= vertices {
        return Err(corrupt(
            "result staging tenant span is outside vertex fence",
        ));
    }
    match value {
        ResultValue::Score(ScoreRow::Vertex { ordinal, .. })
            if !(tenant_first..=tenant_last).contains(&ordinal) =>
        {
            return Err(corrupt("score staging ordinal leaves tenant span"));
        }
        ResultValue::Score(ScoreRow::Similarity { left, right, .. })
            if !(tenant_first..=tenant_last).contains(&left)
                || !(tenant_first..=tenant_last).contains(&right) =>
        {
            return Err(corrupt("similarity staging endpoint leaves tenant span"));
        }
        ResultValue::Membership(MembershipRow { ordinal, community })
            if !(tenant_first..=tenant_last).contains(&ordinal)
                || !(tenant_first..=tenant_last).contains(&community) =>
        {
            return Err(corrupt("membership staging ordinal leaves tenant span"));
        }
        _ => {}
    }
    Ok(ParsedResult {
        key: ResultKey {
            job: text(job)?.to_owned(),
            tenant: text(tenant)?.to_owned(),
            kind,
            tenant_first,
            tenant_last,
        },
        ordinal,
        logical_route: 0,
        value,
    })
}

fn initial_ordinal(key: &ResultKey) -> u32 {
    if key.kind == ResultRowKind::Similarity {
        0
    } else {
        key.tenant_first
    }
}

fn page_capacity(file: ResultFileKind, key: &ResultKey, page_bytes: u32) -> Result<usize> {
    let header = 48_usize
        .checked_add(key.job.len())
        .and_then(|value| value.checked_add(key.tenant.len()))
        .ok_or_else(|| limit("result page header length overflow"))?;
    let row = match (file, key.kind) {
        (ResultFileKind::Scores, ResultRowKind::VertexScore) => 12,
        (ResultFileKind::Scores, ResultRowKind::Similarity) => 20,
        (ResultFileKind::Memberships, ResultRowKind::Membership) => 8,
        _ => return Err(corrupt("result page kind differs from file")),
    };
    (page_bytes as usize)
        .checked_sub(header)
        .map(|available| available / row)
        .filter(|rows| *rows > 0)
        .ok_or_else(|| limit("result key leaves no room for one data row"))
}

fn root_entry_bytes(job: &str, tenant: &str) -> Result<usize> {
    60_usize
        .checked_add(job.len())
        .and_then(|value| value.checked_add(tenant.len()))
        .ok_or_else(|| limit("result root entry length overflow"))
}

fn read_be_u32(bytes: &[u8]) -> Result<u32> {
    Ok(u32::from_be_bytes(bytes.try_into().map_err(|_| {
        corrupt("result staging u32 width differs")
    })?))
}

fn read_score(bytes: &[u8]) -> Result<f64> {
    let bits = u64::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| corrupt("result staging score width differs"))?,
    );
    let value = f64::from_bits(bits);
    if !value.is_finite() || (value == 0.0 && bits != 0) {
        return Err(corrupt("result staging score is non-canonical"));
    }
    Ok(value)
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("result staging identity is not valid UTF-8"))
}

fn checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| limit("result root projection overflow"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("result page row count exceeds u32"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_RESULT_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_RESULT_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;

    use cognivium_index_api::ArtifactFileEmitter;
    use cognivium_page_codec::PageCodecKey;
    use cognivium_types::CommitSeq;

    use super::super::record::ResultTenantSpan;
    use super::super::run::RunEmitter;
    use super::*;
    use crate::format_v2::file::V2FileReader;
    use crate::format_v2::results::root::decode_root;
    use crate::range::query::{ResolvedReadBudget, ResolvedResultReader};
    use crate::range::results::{ResultRangeReader, ResultReadBudget};
    use crate::range::vertices::{VertexRangeReader, VertexReadBudget};

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    fn run_spec() -> RunSpec {
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(41), b"result-final-config").unwrap()
    }

    fn config() -> PagedAnalyticsConfig {
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.page_bytes = 32 * 1024;
        config.analytics.codec = crate::config::CodecChoice::Lz4;
        config.analytics.max_result_rows = 20_000;
        config.layout.maximum_root_bytes = 64 * 1024;
        config
    }

    fn input(records: Vec<RunRecord>) -> RunInput {
        let mut emitter = RunEmitter::from_records(run_spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        RunInput {
            source: Arc::new(Bytes(bytes)),
            summary: emitter.summary().unwrap().clone(),
        }
    }

    fn file_spec(kind: FileKind) -> FileSpec {
        FileSpec {
            kind,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::lz4_fast(),
            snapshot: 41,
            config_digest: run_spec().config_digest,
        }
    }

    fn vertex_reader(count: u32) -> VertexRangeReader {
        vertex_reader_with_override(count, None)
    }

    fn vertex_reader_with_override(
        count: u32,
        other_tenant_from: Option<u32>,
    ) -> VertexRangeReader {
        let records = (0..count)
            .map(|ordinal| {
                let tenant = if other_tenant_from.is_some_and(|first| ordinal >= first) {
                    "tenant-b"
                } else {
                    "tenant-a"
                };
                RunRecord::vertex_ordinal(tenant, &format!("resource-{ordinal}"), ordinal).unwrap()
            })
            .collect();
        let input = input(records);
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut emitter = super::super::final_vertices::create_from_source(
            input.source,
            input.summary,
            u64::from(count),
            &config(),
            run_spec(),
            runtime.clone(),
        )
        .unwrap();
        let mut wire = Vec::new();
        emitter.emit(&mut wire).unwrap();
        VertexRangeReader::open(
            Arc::new(Bytes(wire)),
            file_spec(FileKind::Vertices),
            runtime,
            256 * 1024,
            64 * 1024,
        )
        .unwrap()
        .0
    }

    fn resolved_budget() -> ResolvedReadBudget {
        ResolvedReadBudget {
            results: ResultReadBudget {
                maximum_pages: 2,
                maximum_decoded_bytes: 128 * 1024,
                maximum_decoded_rows: 6_000,
                maximum_returned_rows: 10,
            },
            vertices: VertexReadBudget {
                maximum_pages: 4,
                maximum_decoded_bytes: 256 * 1024,
                maximum_records: 20,
            },
        }
    }

    #[test]
    fn score_run_streams_to_continuation_routes_and_verified_root() {
        let span = ResultTenantSpan::new(0, 2_999).unwrap();
        let mut records = (0..3_000)
            .map(|ordinal| {
                RunRecord::score_result("rank", "tenant-a", ordinal, ordinal as f64, span).unwrap()
            })
            .collect::<Vec<_>>();
        records.extend((0..2_000).map(|pair| {
            RunRecord::similarity_result(
                "rank",
                "tenant-a",
                pair,
                (pair % 3_000, (pair + 1) % 3_000),
                0.5,
                span,
            )
            .unwrap()
        }));
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut emitter = create_emitter(
            Some(input(records)),
            ResultFileKind::Scores,
            3_000,
            &config(),
            run_spec(),
            runtime.clone(),
        )
        .unwrap();
        assert_eq!(emitter.plan().header.layout.record_count, 5_000);
        let mut wire = Vec::new();
        emitter.emit(&mut wire).unwrap();
        let output: Arc<dyn ArtifactByteSource> = Arc::new(Bytes(wire));
        let reader = V2FileReader::open(output.clone(), file_spec(FileKind::Scores)).unwrap();
        reader.verify_all(runtime.clone(), 256 * 1024).unwrap();
        let (bytes, _) = reader.read_root(runtime, 256 * 1024, 64 * 1024).unwrap();
        let root = decode_root(
            ResultFileKind::Scores,
            &bytes,
            64 * 1024,
            reader.header.layout.root_offset,
        )
        .unwrap();
        assert_eq!(
            root.route_range("rank", "tenant-a", ResultRowKind::VertexScore),
            0..2
        );
        assert_eq!(
            root.route_range("rank", "tenant-a", ResultRowKind::Similarity),
            2..4
        );
        assert!(root.routes[0].continues_to_next);
        assert!(root.routes[1].continues_from_previous);
        let (range, _) = ResultRangeReader::open(
            output,
            file_spec(FileKind::Scores),
            PageCodecRuntime::isolated_with_builtins(),
            256 * 1024,
            64 * 1024,
        )
        .unwrap();
        assert_eq!(range.root().vertices, 3_000);
        let budget = ResultReadBudget {
            maximum_pages: 2,
            maximum_decoded_bytes: 128 * 1024,
            maximum_decoded_rows: 6_000,
            maximum_returned_rows: 10,
        };
        let window = range
            .read_scores(
                "rank",
                "tenant-a",
                ResultRowKind::VertexScore,
                2_723,
                5,
                budget,
            )
            .unwrap();
        assert_eq!(window.rows.len(), 5);
        assert_eq!(window.next_offset, Some(2_728));
        assert_eq!(window.receipt.file.checked_pages, 2);
        assert!(
            range
                .read_scores(
                    "rank",
                    "tenant-a",
                    ResultRowKind::VertexScore,
                    2_723,
                    5,
                    ResultReadBudget {
                        maximum_pages: 1,
                        ..budget
                    },
                )
                .is_err()
        );
        let vertices = vertex_reader(3_000);
        let resolved = ResolvedResultReader::new(&range, &vertices);
        let window = resolved
            .read_scores("rank", "tenant-a", 2_723, 5, resolved_budget())
            .unwrap();
        assert_eq!(window.rows.len(), 5);
        assert_eq!(window.receipt.results.returned_rows, 5);
        assert!(window.receipt.vertices.matched_records <= 5);
        assert!(matches!(
            &window.rows[0],
            cognivium_graph_analytics_api::AnalyticsResultRow::Score { vertex, .. }
                if vertex.as_str() == "resource-2723"
        ));
        let similarities = resolved
            .read_similarities("rank", "tenant-a", 0, 2, resolved_budget())
            .unwrap();
        assert_eq!(similarities.rows.len(), 2);
        let mismatched_vertices = vertex_reader_with_override(3_000, Some(2_723));
        let mismatched = ResolvedResultReader::new(&range, &mismatched_vertices);
        assert!(
            mismatched
                .read_scores("rank", "tenant-a", 2_723, 1, resolved_budget())
                .is_err()
        );
    }

    #[test]
    fn membership_and_empty_runs_emit_explicit_roots() {
        let span = ResultTenantSpan::new(0, 4_999).unwrap();
        let records = (0..5_000)
            .map(|ordinal| {
                RunRecord::membership_result("wcc", "tenant-a", ordinal, 0, span).unwrap()
            })
            .collect();
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut emitter = create_emitter(
            Some(input(records)),
            ResultFileKind::Memberships,
            5_000,
            &config(),
            run_spec(),
            runtime.clone(),
        )
        .unwrap();
        assert_eq!(emitter.plan().header.layout.record_count, 5_000);
        let mut wire = Vec::new();
        emitter.emit(&mut wire).unwrap();
        let output: Arc<dyn ArtifactByteSource> = Arc::new(Bytes(wire));
        let reader = V2FileReader::open(output.clone(), file_spec(FileKind::Memberships)).unwrap();
        let (bytes, _) = reader
            .read_root(runtime.clone(), 256 * 1024, 64 * 1024)
            .unwrap();
        let root = decode_root(
            ResultFileKind::Memberships,
            &bytes,
            64 * 1024,
            reader.header.layout.root_offset,
        )
        .unwrap();
        assert_eq!(root.routes.len(), 2);
        let (range, _) = ResultRangeReader::open(
            output,
            file_spec(FileKind::Memberships),
            PageCodecRuntime::isolated_with_builtins(),
            256 * 1024,
            64 * 1024,
        )
        .unwrap();
        let window = range
            .read_memberships(
                "wcc",
                "tenant-a",
                4_086,
                5,
                ResultReadBudget {
                    maximum_pages: 2,
                    maximum_decoded_bytes: 128 * 1024,
                    maximum_decoded_rows: 6_000,
                    maximum_returned_rows: 10,
                },
            )
            .unwrap();
        assert_eq!(window.rows.len(), 5);
        assert_eq!(window.next_offset, Some(4_091));
        assert_eq!(window.receipt.file.checked_pages, 2);
        let vertices = vertex_reader(5_000);
        let resolved = ResolvedResultReader::new(&range, &vertices);
        let window = resolved
            .read_memberships("wcc", "tenant-a", 4_086, 5, resolved_budget())
            .unwrap();
        assert_eq!(window.rows.len(), 5);
        assert_eq!(window.next_offset, Some(4_091));

        let mut empty = create_emitter(
            None,
            ResultFileKind::Scores,
            0,
            &config(),
            run_spec(),
            runtime,
        )
        .unwrap();
        assert_eq!(empty.plan().header.layout.record_count, 0);
        let mut empty_wire = Vec::new();
        empty.emit(&mut empty_wire).unwrap();
        assert!(!empty_wire.is_empty());
    }

    #[test]
    fn finalizer_rejects_noncanonical_scratch_value() {
        let span = ResultTenantSpan::new(0, 0).unwrap();
        let valid = RunRecord::score_result("rank", "tenant", 0, 0.0, span).unwrap();
        let mut value = valid.value().to_vec();
        let sign = value.len() - 1;
        value[sign] = 0x80;
        let damaged = RunRecord::new(valid.kind(), valid.key().to_vec(), value).unwrap();
        let result = create_emitter(
            Some(input(vec![damaged])),
            ResultFileKind::Scores,
            1,
            &config(),
            run_spec(),
            PageCodecRuntime::isolated_with_builtins(),
        );
        assert!(result.is_err());
    }
}
