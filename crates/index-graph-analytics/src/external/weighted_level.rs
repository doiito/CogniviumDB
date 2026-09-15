use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{
    DecodedPage, DecodedPageSource, DecodedPageSourceFactory, PagePlacement, V2FileEmitter,
};
use crate::format_v2::page::PageKind;
use crate::format_v2::weighted::{
    WeightedLevelRecord, WeightedPageShape, WeightedRoot, WeightedRoute, encode_data_page,
    encode_root, weighted_fence,
};

use super::run::{RunReader, RunSpec, RunSummary};

const DATA_HEADER_BYTES: usize = 64;
const RECORD_BYTES: usize = 16;

pub(crate) trait WeightedRecordSource: std::fmt::Debug + Send {
    fn next_record(&mut self) -> Result<Option<WeightedLevelRecord>>;
}

pub(crate) trait WeightedRecordSourceFactory: std::fmt::Debug + Send + Sync {
    fn open(&self) -> Result<Box<dyn WeightedRecordSource>>;
}

#[derive(Debug, Clone)]
struct RunRecordFactory {
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    summary: RunSummary,
}

#[derive(Debug)]
struct RunRecordAdapter {
    reader: RunReader,
}

impl WeightedRecordSourceFactory for RunRecordFactory {
    fn open(&self) -> Result<Box<dyn WeightedRecordSource>> {
        Ok(Box::new(RunRecordAdapter {
            reader: RunReader::open(self.source.clone(), self.spec, &self.summary)?,
        }))
    }
}

impl WeightedRecordSource for RunRecordAdapter {
    fn next_record(&mut self) -> Result<Option<WeightedLevelRecord>> {
        let Some(record) = self.reader.next_record()? else {
            return Ok(None);
        };
        let (source, destination, weight) = record.decode_weighted_edge()?;
        Ok(Some(WeightedLevelRecord {
            source,
            destination,
            weight,
        }))
    }
}

pub(crate) fn weighted_run_factory(
    source: Arc<dyn ArtifactByteSource>,
    spec: RunSpec,
    summary: RunSummary,
) -> Arc<dyn WeightedRecordSourceFactory> {
    Arc::new(RunRecordFactory {
        source,
        spec,
        summary,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_weighted_level_emitter(
    spec: FileSpec,
    vertices: u32,
    expected_records: u64,
    expected_weight: u64,
    maximum_root_bytes: u32,
    codecs: PageCodecRuntime,
    records: Arc<dyn WeightedRecordSourceFactory>,
) -> Result<V2FileEmitter> {
    if spec.kind != FileKind::WeightedLevel
        || vertices == 0
        || (expected_records == 0) != (expected_weight == 0)
        || maximum_root_bytes < spec.page_payload_bytes
    {
        return Err(contract("weighted level emitter specification is invalid"));
    }
    let factory = WeightedPageFactory {
        records,
        vertices,
        expected_records,
        expected_weight,
        page_bytes: spec.page_payload_bytes,
        maximum_root_bytes,
    };
    let emitter = V2FileEmitter::new(spec, Box::new(factory), codecs)?;
    if emitter.plan().header.layout.record_count != expected_records {
        return Err(corrupt("weighted level plan record total differs"));
    }
    Ok(emitter)
}

#[derive(Debug)]
struct WeightedPageFactory {
    records: Arc<dyn WeightedRecordSourceFactory>,
    vertices: u32,
    expected_records: u64,
    expected_weight: u64,
    page_bytes: u32,
    maximum_root_bytes: u32,
}

impl DecodedPageSourceFactory for WeightedPageFactory {
    fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
        let records_per_page = (self.page_bytes as usize)
            .checked_sub(DATA_HEADER_BYTES)
            .map(|bytes| bytes / RECORD_BYTES)
            .filter(|records| *records > 0)
            .ok_or_else(|| limit("weighted page cannot contain one record"))?;
        Ok(Box::new(WeightedPageSource {
            source: self.records.open()?,
            vertices: self.vertices,
            expected_records: self.expected_records,
            expected_weight: self.expected_weight,
            page_bytes: self.page_bytes,
            maximum_root_bytes: self.maximum_root_bytes,
            records_per_page,
            previous: None,
            pending: None,
            seen_records: 0,
            seen_weight: 0,
            continues_from_previous: false,
            data_exhausted: false,
            pending_page: None,
            routes: Vec::new(),
            root: None,
            root_cursor: 0,
        }))
    }
}

#[derive(Debug, Clone, Copy)]
struct PendingPage {
    shape: WeightedPageShape,
    first_fence: [u8; 32],
    last_fence: [u8; 32],
}

#[derive(Debug)]
struct WeightedPageSource {
    source: Box<dyn WeightedRecordSource>,
    vertices: u32,
    expected_records: u64,
    expected_weight: u64,
    page_bytes: u32,
    maximum_root_bytes: u32,
    records_per_page: usize,
    previous: Option<WeightedLevelRecord>,
    pending: Option<WeightedLevelRecord>,
    seen_records: u64,
    seen_weight: u64,
    continues_from_previous: bool,
    data_exhausted: bool,
    pending_page: Option<PendingPage>,
    routes: Vec<WeightedRoute>,
    root: Option<Vec<u8>>,
    root_cursor: usize,
}

impl DecodedPageSource for WeightedPageSource {
    fn next_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.pending_page.is_some() {
            return Err(contract("weighted page placement callback was skipped"));
        }
        if self.data_exhausted {
            return self.next_root_page();
        }
        let first_record_ordinal = self.seen_records;
        let continues_from_previous = self.continues_from_previous;
        let mut page = Vec::new();
        page.try_reserve_exact(self.records_per_page)
            .map_err(|_| limit("weighted page record allocation failed"))?;
        while page.len() < self.records_per_page {
            let candidate = match self.pending.take() {
                Some(record) => Some(record),
                None => self.source.next_record()?,
            };
            let Some(candidate) = candidate else {
                self.finish_source()?;
                break;
            };
            self.accept(candidate)?;
            page.push(candidate);
        }
        if page.is_empty() {
            return self.next_root_page();
        }
        if !self.data_exhausted {
            self.pending = self.source.next_record()?;
            if let Some(candidate) = self.pending {
                self.validate_after_previous(candidate)?;
            } else {
                self.finish_source()?;
            }
        }
        let continues_to_next = self.pending.is_some_and(|next| {
            page.last()
                .is_some_and(|record| record.source == next.source)
        });
        self.continues_from_previous = continues_to_next;
        self.build_page(
            page,
            first_record_ordinal,
            continues_from_previous,
            continues_to_next,
        )
    }

    fn record_placement(&mut self, page: &DecodedPage, placement: PagePlacement) -> Result<()> {
        if page.kind != PageKind::Data {
            return Ok(());
        }
        let pending = self
            .pending_page
            .take()
            .ok_or_else(|| contract("weighted data placement has no page shape"))?;
        if page.record_count != pending.shape.record_count
            || page.first_fence != pending.first_fence
            || page.last_fence != pending.last_fence
            || placement.page_id != self.routes.len() as u64
        {
            return Err(contract("weighted page placement differs from shape"));
        }
        let projected_root = self
            .routes
            .len()
            .checked_add(1)
            .and_then(|routes| routes.checked_mul(48))
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or_else(|| limit("weighted root projection overflow"))?;
        if projected_root > self.maximum_root_bytes as usize {
            return Err(limit("weighted routes exceed maximum root bytes"));
        }
        self.routes
            .try_reserve(1)
            .map_err(|_| limit("weighted route allocation failed"))?;
        self.routes.push(WeightedRoute {
            continues_from_previous: pending.shape.continues_from_previous,
            continues_to_next: pending.shape.continues_to_next,
            first_source: pending.shape.first_source,
            last_source: pending.shape.last_source,
            page_id: u32::try_from(placement.page_id)
                .map_err(|_| limit("weighted page id exceeds u32"))?,
            offset: placement.offset,
            span_bytes: u32::try_from(placement.span_bytes)
                .map_err(|_| limit("weighted page span exceeds u32"))?,
            record_count: pending.shape.record_count,
            first_record_ordinal: pending.shape.first_record_ordinal,
            weight_sum: pending.shape.weight_sum,
        });
        Ok(())
    }
}

impl WeightedPageSource {
    fn validate_after_previous(&self, record: WeightedLevelRecord) -> Result<()> {
        if record.source >= self.vertices
            || record.destination >= self.vertices
            || record.weight == 0
        {
            return Err(corrupt(
                "weighted source record is outside its vertex fence",
            ));
        }
        if self.previous.is_some_and(|previous| {
            (previous.source, previous.destination) >= (record.source, record.destination)
        }) {
            return Err(corrupt("weighted source records are not strictly ordered"));
        }
        Ok(())
    }

    fn accept(&mut self, record: WeightedLevelRecord) -> Result<()> {
        self.validate_after_previous(record)?;
        self.seen_records = self
            .seen_records
            .checked_add(1)
            .ok_or_else(|| limit("weighted source record count overflow"))?;
        self.seen_weight = self
            .seen_weight
            .checked_add(record.weight)
            .ok_or_else(|| limit("weighted source weight overflow"))?;
        if self.seen_records > self.expected_records || self.seen_weight > self.expected_weight {
            return Err(corrupt("weighted source exceeds declared totals"));
        }
        self.previous = Some(record);
        Ok(())
    }

    fn finish_source(&mut self) -> Result<()> {
        if self.seen_records != self.expected_records || self.seen_weight != self.expected_weight {
            return Err(corrupt("weighted source ended before declared totals"));
        }
        self.data_exhausted = true;
        Ok(())
    }

    fn build_page(
        &mut self,
        records: Vec<WeightedLevelRecord>,
        first_record_ordinal: u64,
        continues_from_previous: bool,
        continues_to_next: bool,
    ) -> Result<Option<DecodedPage>> {
        let first = *records
            .first()
            .ok_or_else(|| contract("weighted page has no first record"))?;
        let last = *records
            .last()
            .ok_or_else(|| contract("weighted page has no last record"))?;
        let weight_sum = records.iter().try_fold(0_u64, |sum, record| {
            sum.checked_add(record.weight)
                .ok_or_else(|| limit("weighted page weight overflow"))
        })?;
        let shape = WeightedPageShape {
            continues_from_previous,
            continues_to_next,
            record_count: u32::try_from(records.len())
                .map_err(|_| limit("weighted page records exceed u32"))?,
            first_source: first.source,
            last_source: last.source,
            first_record_ordinal,
            weight_sum,
        };
        let first_fence = weighted_fence(first.source, first.destination);
        let last_fence = weighted_fence(last.source, last.destination);
        let payload = encode_data_page(
            &records,
            self.vertices,
            first_record_ordinal,
            continues_from_previous,
            continues_to_next,
            self.page_bytes,
        )?;
        self.pending_page = Some(PendingPage {
            shape,
            first_fence,
            last_fence,
        });
        Ok(Some(DecodedPage {
            kind: PageKind::Data,
            record_count: shape.record_count,
            first_fence,
            last_fence,
            payload,
        }))
    }

    fn next_root_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.root.is_none() {
            if !self.data_exhausted || self.pending.is_some() {
                return Err(contract("weighted root started before data ended"));
            }
            self.root = Some(encode_root(
                &WeightedRoot {
                    vertices: self.vertices,
                    records: self.seen_records,
                    total_weight: self.seen_weight,
                    routes: self.routes.clone(),
                },
                self.maximum_root_bytes,
            )?);
        }
        let root = self.root.as_ref().expect("weighted root initialized");
        if self.root_cursor == root.len() {
            return Ok(None);
        }
        let end = self
            .root_cursor
            .checked_add(self.page_bytes as usize)
            .ok_or_else(|| limit("weighted root cursor overflow"))?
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

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_WEIGHTED_LEVEL", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
    use cognivium_page_codec::PageCodecKey;

    use super::*;
    use crate::external::algorithm::weighted::{
        DiskWeightedLevel, WeightedEdge, WeightedEdgeVisitor, WeightedLevelAccess,
    };
    use crate::format_v2::file::V2FileReader;
    use crate::format_v2::weighted::decode_root;
    use crate::range::weighted::{WeightedRangeReader, WeightedReadBudget, WeightedRecordVisitor};

    #[derive(Debug)]
    struct VecFactory(Vec<WeightedLevelRecord>);

    #[derive(Debug)]
    struct VecSource(std::vec::IntoIter<WeightedLevelRecord>);

    impl WeightedRecordSourceFactory for VecFactory {
        fn open(&self) -> Result<Box<dyn WeightedRecordSource>> {
            Ok(Box::new(VecSource(self.0.clone().into_iter())))
        }
    }

    impl WeightedRecordSource for VecSource {
        fn next_record(&mut self) -> Result<Option<WeightedLevelRecord>> {
            Ok(self.0.next())
        }
    }

    #[derive(Debug)]
    struct Bytes {
        data: Vec<u8>,
        calls: AtomicU64,
    }

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(&self.data[start..end]);
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct Collect(Vec<WeightedLevelRecord>);

    impl WeightedRecordVisitor for Collect {
        fn visit(&mut self, record: WeightedLevelRecord) -> Result<()> {
            self.0.push(record);
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct EdgeCollect(Vec<WeightedEdge>);

    impl WeightedEdgeVisitor for EdgeCollect {
        fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
            self.0.push(edge);
            Ok(())
        }
    }

    fn spec(codec: PageCodecKey) -> FileSpec {
        FileSpec {
            kind: FileKind::WeightedLevel,
            page_payload_bytes: 32 * 1024,
            default_codec: codec,
            snapshot: 31,
            config_digest: *blake3::hash(b"weighted-level-test").as_bytes(),
        }
    }

    #[test]
    fn two_pass_emitter_compresses_continuations_and_verifies_all() {
        let records = (0..3_000)
            .map(|destination| WeightedLevelRecord {
                source: 0,
                destination,
                weight: u64::from(destination) + 1,
            })
            .collect::<Vec<_>>();
        let expected_weight = records.iter().map(|record| record.weight).sum();
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let file_spec = spec(PageCodecKey::lz4_fast());
        let mut emitter = create_weighted_level_emitter(
            file_spec,
            3_001,
            records.len() as u64,
            expected_weight,
            64 * 1024,
            runtime.clone(),
            Arc::new(VecFactory(records)),
        )
        .unwrap();
        assert!(emitter.plan().header.layout.page_count >= 3);
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let bytes = Arc::new(Bytes {
            data: bytes,
            calls: AtomicU64::new(0),
        });
        let reader = V2FileReader::open(bytes.clone(), file_spec).unwrap();
        let receipt = reader.verify_all(runtime.clone(), 256 * 1024).unwrap();
        assert_eq!(receipt.records, 3_000);
        let (root, _) = reader.read_root(runtime, 256 * 1024, 64 * 1024).unwrap();
        let root = decode_root(&root, 64 * 1024, reader.header.layout.root_offset).unwrap();
        assert_eq!(root.records, 3_000);
        assert_eq!(root.total_weight, expected_weight);
        assert_eq!(root.routes.len(), 2);
        assert!(root.routes[0].continues_to_next);
        assert!(root.routes[1].continues_from_previous);

        let (range, opened) = WeightedRangeReader::open_verified(
            bytes.clone(),
            file_spec,
            PageCodecRuntime::isolated_with_builtins(),
            256 * 1024,
            64 * 1024,
        )
        .unwrap();
        assert_eq!(range.root(), &root);
        assert!(opened.checked_pages > root.routes.len() as u64);
        let calls = bytes.calls.load(Ordering::Relaxed);
        let exact = WeightedReadBudget {
            maximum_pages: 2,
            maximum_decoded_bytes: 2 * 64 + 3_000 * 16,
            maximum_records: 3_000,
        };
        assert!(
            range
                .scan(
                    WeightedReadBudget {
                        maximum_decoded_bytes: exact.maximum_decoded_bytes - 1,
                        ..exact
                    },
                    &mut Collect::default(),
                )
                .is_err()
        );
        assert_eq!(bytes.calls.load(Ordering::Relaxed), calls);
        let mut collect = Collect::default();
        let scan = range.scan(exact, &mut collect).unwrap();
        assert_eq!(collect.0.len(), 3_000);
        assert_eq!(scan.matched_records, 3_000);
        assert_eq!(scan.matched_weight, expected_weight);
        assert_eq!(scan.adjacency_slices, 1);
        assert_eq!(scan.file.checked_pages, 2);
        let mut sparse = Collect::default();
        let sparse_scan = range.scan_vertices(&[0], exact, &mut sparse).unwrap();
        assert_eq!(sparse.0, collect.0);
        assert_eq!(sparse_scan.matched_records, 3_000);
        let disk = DiskWeightedLevel::new(range);
        let mut edges = EdgeCollect::default();
        let disk_receipt = disk
            .scan(
                cognivium_graph_analytics_api::GraphReadBudget {
                    maximum_io_units: 2,
                    maximum_decoded_bytes: exact.maximum_decoded_bytes,
                    maximum_edges: 3_000,
                },
                &mut edges,
            )
            .unwrap();
        assert_eq!(disk.vertex_count(), 3_001);
        assert_eq!(disk.maximum_records(), 3_000);
        assert_eq!(disk_receipt.records, 3_000);
        assert_eq!(disk_receipt.total_weight, expected_weight);
        assert_eq!(disk_receipt.graph.backend_reads, 1);
    }

    #[test]
    fn source_order_and_declared_totals_fail_closed() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let duplicate = vec![
            WeightedLevelRecord {
                source: 0,
                destination: 1,
                weight: 1,
            },
            WeightedLevelRecord {
                source: 0,
                destination: 1,
                weight: 2,
            },
        ];
        assert!(
            create_weighted_level_emitter(
                spec(PageCodecKey::raw()),
                2,
                2,
                3,
                64 * 1024,
                runtime.clone(),
                Arc::new(VecFactory(duplicate)),
            )
            .is_err()
        );
        assert!(
            create_weighted_level_emitter(
                spec(PageCodecKey::raw()),
                2,
                1,
                9,
                64 * 1024,
                runtime,
                Arc::new(VecFactory(vec![WeightedLevelRecord {
                    source: 0,
                    destination: 1,
                    weight: 1,
                }])),
            )
            .is_err()
        );
    }
}
