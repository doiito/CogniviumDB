use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::ordinal::VertexOrdinalRun;
use super::record::RecordKind;
use super::run::{RunReader, RunSpec, RunSummary};
use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{
    DecodedPage, DecodedPageSource, DecodedPageSourceFactory, PagePlacement, V2FileEmitter,
};
use crate::format_v2::page::PageKind;
use crate::format_v2::vertices::{
    VertexIdentity, VertexPageSizer, VertexRoot, VertexRoute, encode_data_page, encode_root,
    ordinal_fence,
};
use crate::paged::PagedAnalyticsConfig;

#[allow(dead_code)]
pub(crate) fn create_vertex_emitter(
    vertices: &VertexOrdinalRun,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
) -> Result<V2FileEmitter> {
    let artifact = workspace.open_scratch(vertices.run.artifact.id)?;
    if artifact.digest != vertices.run.artifact.digest
        || artifact.bytes != vertices.run.artifact.bytes
    {
        return Err(corrupt(
            "vertex ordinal run identity changed before final planning",
        ));
    }
    create_from_source(
        artifact.source,
        vertices.run.summary.clone(),
        vertices.vertices,
        config,
        run_spec,
        codecs,
    )
}

pub(crate) fn create_from_source(
    source: Arc<dyn ArtifactByteSource>,
    summary: RunSummary,
    expected_vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
) -> Result<V2FileEmitter> {
    if summary.records != expected_vertices {
        return Err(corrupt(
            "vertex ordinal count differs before final planning",
        ));
    }
    let file_spec = FileSpec {
        kind: FileKind::Vertices,
        page_payload_bytes: config.analytics.page_bytes,
        default_codec: config.analytics.codec.key(),
        snapshot: run_spec.snapshot.0,
        config_digest: run_spec.config_digest,
    };
    let factory = VertexPageFactory {
        source,
        summary,
        run_spec,
        expected_vertices,
        maximum_root_bytes: config.layout.maximum_root_bytes,
    };
    let emitter = V2FileEmitter::new(file_spec, Box::new(factory), codecs)?;
    if emitter.plan().header.layout.record_count != expected_vertices {
        return Err(corrupt(
            "final vertex file plan differs from ordinal run count",
        ));
    }
    Ok(emitter)
}

#[derive(Debug)]
struct VertexPageFactory {
    source: Arc<dyn ArtifactByteSource>,
    summary: RunSummary,
    run_spec: RunSpec,
    expected_vertices: u64,
    maximum_root_bytes: u32,
}

impl DecodedPageSourceFactory for VertexPageFactory {
    fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
        let reader = RunReader::open(self.source.clone(), self.run_spec, &self.summary)?;
        Ok(Box::new(VertexPageSource {
            reader,
            page_bytes: self.run_spec.page_payload_bytes,
            maximum_root_bytes: self.maximum_root_bytes,
            expected_vertices: self.expected_vertices,
            next_ordinal: 0,
            pending: None,
            data_exhausted: false,
            routes: Vec::new(),
            root: None,
            root_cursor: 0,
        }))
    }
}

#[derive(Debug)]
struct VertexPageSource {
    reader: RunReader,
    page_bytes: u32,
    maximum_root_bytes: u32,
    expected_vertices: u64,
    next_ordinal: u64,
    pending: Option<VertexIdentity>,
    data_exhausted: bool,
    routes: Vec<VertexRoute>,
    root: Option<Vec<u8>>,
    root_cursor: usize,
}

impl DecodedPageSource for VertexPageSource {
    fn next_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.data_exhausted {
            return self.next_root_page();
        }
        let mut records = Vec::new();
        let mut sizer = VertexPageSizer::new(self.page_bytes)?;
        loop {
            let candidate = match self.pending.take() {
                Some(record) => Some(record),
                None => self.next_vertex()?,
            };
            let Some(candidate) = candidate else {
                self.data_exhausted = true;
                break;
            };
            if !sizer.try_push(&candidate)? {
                self.pending = Some(candidate);
                break;
            }
            records.push(candidate);
        }
        if records.is_empty() {
            return self.next_root_page();
        }
        let payload = encode_data_page(&records, self.page_bytes)?;
        let first = records[0].ordinal;
        let last = records[records.len() - 1].ordinal;
        Ok(Some(DecodedPage {
            kind: PageKind::Data,
            record_count: records.len() as u32,
            first_fence: ordinal_fence(first),
            last_fence: ordinal_fence(last),
            payload,
        }))
    }

    fn record_placement(&mut self, page: &DecodedPage, placement: PagePlacement) -> Result<()> {
        if page.kind != PageKind::Data {
            return Ok(());
        }
        let first_ordinal = fence_ordinal(page.first_fence)?;
        let last_ordinal = fence_ordinal(page.last_fence)?;
        let projected_root = 32_usize
            .checked_add(
                self.routes
                    .len()
                    .checked_add(1)
                    .and_then(|entries| entries.checked_mul(32))
                    .ok_or_else(|| limit("vertex route projection overflow"))?,
            )
            .ok_or_else(|| limit("vertex root projection overflow"))?;
        if projected_root > self.maximum_root_bytes as usize {
            return Err(limit("vertex routes exceed maximum root bytes"));
        }
        self.routes
            .try_reserve(1)
            .map_err(|_| limit("vertex route allocation failed"))?;
        self.routes.push(VertexRoute {
            first_ordinal,
            last_ordinal,
            page_id: placement.page_id,
            offset: placement.offset,
            span_bytes: u32::try_from(placement.span_bytes)
                .map_err(|_| limit("vertex physical page span exceeds u32"))?,
            record_count: page.record_count,
        });
        Ok(())
    }
}

impl VertexPageSource {
    fn next_vertex(&mut self) -> Result<Option<VertexIdentity>> {
        let Some(record) = self.reader.next_record()? else {
            if self.next_ordinal != self.expected_vertices {
                return Err(corrupt("vertex ordinal run ended before expected count"));
            }
            return Ok(None);
        };
        if record.kind() != RecordKind::VertexOrdinal {
            return Err(corrupt("final vertex source contains another record kind"));
        }
        let key = record.key_fields()?;
        let value = record.value_fields()?;
        let ([tenant, vertex], [ordinal]) = (key.as_slice(), value.as_slice()) else {
            return Err(corrupt("final vertex record field count differs"));
        };
        let ordinal = u32::from_be_bytes(
            ordinal
                .as_ref()
                .try_into()
                .map_err(|_| corrupt("final vertex ordinal width differs"))?,
        );
        if u64::from(ordinal) != self.next_ordinal || self.next_ordinal >= self.expected_vertices {
            return Err(corrupt("final vertex ordinal is not contiguous"));
        }
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("final vertex ordinal count overflow"))?;
        Ok(Some(VertexIdentity {
            ordinal,
            tenant: text(tenant)?.to_owned(),
            vertex: text(vertex)?.to_owned(),
        }))
    }

    fn next_root_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.root.is_none() {
            if self.next_ordinal != self.expected_vertices || self.pending.is_some() {
                return Err(corrupt("vertex root started before data completed"));
            }
            self.root = Some(encode_root(
                &VertexRoot {
                    vertices: self.expected_vertices,
                    routes: self.routes.clone(),
                },
                self.maximum_root_bytes,
            )?);
        }
        let root = self.root.as_ref().expect("root initialized");
        if self.root_cursor == root.len() {
            return Ok(None);
        }
        let end = self
            .root_cursor
            .checked_add(self.page_bytes as usize)
            .ok_or_else(|| limit("vertex root page cursor overflow"))?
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

fn fence_ordinal(fence: [u8; 32]) -> Result<u32> {
    if fence[0] != 1 || fence[5..].iter().any(|byte| *byte != 0) {
        return Err(corrupt("vertex ordinal fence has a non-zero suffix"));
    }
    Ok(u32::from_be_bytes(fence[1..5].try_into().map_err(
        |_| corrupt("vertex ordinal fence width differs"),
    )?))
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("final vertex identity is not valid UTF-8"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_FINAL_VERTICES", message)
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

    use super::super::record::RunRecord;
    use super::super::run::RunEmitter;
    use super::*;
    use crate::format_v2::file::V2FileReader;
    use crate::format_v2::vertices::{VertexIdentity, decode_root};
    use crate::range::vertices::{VertexIdentityVisitor, VertexRangeReader, VertexReadBudget};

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
        RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(22), b"vertex-final-config").unwrap()
    }

    fn source(count: u32) -> (Arc<dyn ArtifactByteSource>, RunSummary) {
        let records = (0..count)
            .map(|ordinal| {
                RunRecord::vertex_ordinal(
                    "tenant",
                    &format!("resource-{ordinal:05}-{}", "x".repeat(80)),
                    ordinal,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut emitter = RunEmitter::from_records(run_spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let summary = emitter.summary().unwrap().clone();
        (Arc::new(Bytes(bytes)), summary)
    }

    fn config(codec: PageCodecKey) -> PagedAnalyticsConfig {
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.page_bytes = 32 * 1024;
        config.analytics.codec = if codec == PageCodecKey::raw() {
            crate::config::CodecChoice::Raw
        } else {
            crate::config::CodecChoice::Lz4
        };
        config.layout.maximum_root_bytes = 64 * 1024;
        config
    }

    #[derive(Debug, Default)]
    struct IdentityScan {
        records: u64,
        previous: Option<u32>,
    }

    impl VertexIdentityVisitor for IdentityScan {
        fn visit(&mut self, identity: &VertexIdentity) -> Result<()> {
            if self
                .previous
                .is_some_and(|previous| previous.checked_add(1) != Some(identity.ordinal))
            {
                return Err(corrupt("test vertex scan ordinal gap"));
            }
            self.previous = Some(identity.ordinal);
            self.records += 1;
            Ok(())
        }
    }

    #[test]
    fn ordinal_run_streams_to_routed_vertices_and_verified_root() {
        let count = 5_000;
        let (source, summary) = source(count);
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let config = config(PageCodecKey::lz4_fast());
        let mut emitter = create_from_source(
            source,
            summary,
            u64::from(count),
            &config,
            run_spec(),
            runtime.clone(),
        )
        .unwrap();
        assert_eq!(emitter.plan().header.layout.record_count, u64::from(count));
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let output: Arc<dyn ArtifactByteSource> = Arc::new(Bytes(bytes));
        let file_spec = FileSpec {
            kind: FileKind::Vertices,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::lz4_fast(),
            snapshot: 22,
            config_digest: run_spec().config_digest,
        };
        let reader = V2FileReader::open(output.clone(), file_spec).unwrap();
        reader.verify_all(runtime.clone(), 256 * 1024).unwrap();
        let (root, receipt) = reader
            .read_root(runtime.clone(), 256 * 1024, 64 * 1024)
            .unwrap();
        let root = decode_root(&root, 64 * 1024, reader.header.layout.root_offset).unwrap();
        assert_eq!(root.vertices, u64::from(count));
        assert!(root.routes.len() > 1);
        assert_eq!(root.route(count - 1), root.routes.last().copied());
        assert!(receipt.range.backend_reads <= receipt.range.logical_reads);

        let (range, root_receipt) =
            VertexRangeReader::open(output, file_spec, runtime, 256 * 1024, 64 * 1024).unwrap();
        assert_eq!(range.root(), &root);
        assert!(root_receipt.checked_pages > 0);
        let budget = VertexReadBudget {
            maximum_pages: 64,
            maximum_decoded_bytes: 8 * 1024 * 1024,
            maximum_records: u64::from(count),
        };
        let (last, lookup_receipt) = range.read_identity(count - 1, budget).unwrap();
        assert_eq!(last.ordinal, count - 1);
        assert_eq!(last.tenant, "tenant");
        assert!(last.vertex.starts_with("resource-04999-"));
        assert_eq!(lookup_receipt.matched_records, 1);

        let requested = [0, 1, count - 1];
        let (batch, batch_receipt) = range.read_identities(&requested, budget).unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|identity| identity.ordinal)
                .collect::<Vec<_>>(),
            requested
        );
        assert_eq!(batch_receipt.matched_records, requested.len() as u64);
        assert!(batch_receipt.file.checked_pages < requested.len() as u64);

        let mut scan = IdentityScan::default();
        let scan_receipt = range.scan(budget, &mut scan).unwrap();
        assert_eq!(scan.records, u64::from(count));
        assert_eq!(scan.previous, Some(count - 1));
        assert!(scan_receipt.file.range.backend_reads < scan_receipt.file.range.logical_reads);
        assert!(range.read_identity(count, budget).is_err());
        assert!(range.read_identities(&[1, 1], budget).is_err());
    }

    #[test]
    fn empty_vertex_run_produces_an_explicit_empty_root() {
        let (source, summary) = source(0);
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let config = config(PageCodecKey::raw());
        let mut emitter =
            create_from_source(source, summary, 0, &config, run_spec(), runtime.clone()).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let reader = V2FileReader::open(
            Arc::new(Bytes(bytes)),
            FileSpec {
                kind: FileKind::Vertices,
                page_payload_bytes: 32 * 1024,
                default_codec: PageCodecKey::raw(),
                snapshot: 22,
                config_digest: run_spec().config_digest,
            },
        )
        .unwrap();
        let (root, _) = reader.read_root(runtime, 256 * 1024, 64 * 1024).unwrap();
        assert_eq!(
            decode_root(&root, 64 * 1024, reader.header.layout.root_offset)
                .unwrap()
                .vertices,
            0
        );
    }
}
