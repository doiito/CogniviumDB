use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{
    ExecutionMetadata, GraphAnalyticsQuery, GraphAnalyticsResponse,
};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactRangeSnapshot, DeltaOperation, Index, IndexDelta, IndexDescriptor, IndexIntegrityDepth,
    IndexQuery, IndexScrubReport, IndexStatistics, IndexWatermark, MutableIndex,
    scrub_range_artifact,
};
use cognivium_integer_codec::IntegerCodecRegistry;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{CandidateSet, CommitSeq};

use super::open::{ControlOpenReceipt, open_controls};
use super::query::{ResolvedReadBudget, ResolvedResultReader};
use super::results::{ResultRangeReader, ResultReadBudget};
use super::topology::TopologyRangeReader;
use super::vertices::{VertexRangeReader, VertexReadBudget};
use crate::config::JobConfig;
use crate::external::final_control::JobControl;
use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::V2ReadReceipt;
use crate::model::{algorithm, job_seed as configured_seed};
use crate::paged::PagedAnalyticsConfig;
use crate::{MEMBERSHIPS_FILE, SCORES_FILE, TOPOLOGY_FILE, VERTICES_FILE};

#[derive(Debug, Clone, Copy)]
struct RuntimeState {
    observed_head: CommitSeq,
    stale_since: Option<CommitSeq>,
}

#[derive(Debug)]
pub(crate) struct PagedGraphAnalyticsIndex {
    descriptor: IndexDescriptor,
    config: PagedAnalyticsConfig,
    controls: ControlOpenReceipt,
    vertices: VertexRangeReader,
    topology: TopologyRangeReader,
    scores: ResultRangeReader,
    memberships: ResultRangeReader,
    jobs: BTreeMap<String, JobControl>,
    artifact: Arc<ArtifactRangeSnapshot>,
    watermark: IndexWatermark,
    runtime: RwLock<RuntimeState>,
    resident_bytes: u64,
}

pub(crate) fn open_index(
    descriptor: IndexDescriptor,
    config: PagedAnalyticsConfig,
    canonical_config: &[u8],
    artifact: ArtifactRangeSnapshot,
) -> Result<PagedGraphAnalyticsIndex> {
    let controls = open_controls(&descriptor, &config, &artifact)?;
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let digest = *blake3::hash(canonical_config).as_bytes();
    let snapshot = controls.metadata.source_snapshot;
    let spec = |kind| FileSpec {
        kind,
        page_payload_bytes: config.analytics.page_bytes,
        default_codec: config.analytics.codec.key(),
        snapshot,
        config_digest: digest,
    };
    let (vertices, _) = VertexRangeReader::open(
        source(&artifact, VERTICES_FILE)?,
        spec(FileKind::Vertices),
        codecs.clone(),
        config.layout.maximum_extent_bytes,
        config.layout.maximum_root_bytes,
    )?;
    let (topology, _) = TopologyRangeReader::open(
        source(&artifact, TOPOLOGY_FILE)?,
        spec(FileKind::Topology),
        codecs.clone(),
        Arc::new(IntegerCodecRegistry::with_builtins()),
        config.layout.maximum_extent_bytes,
        config.layout.maximum_root_bytes,
    )?;
    let (scores, _) = ResultRangeReader::open(
        source(&artifact, SCORES_FILE)?,
        spec(FileKind::Scores),
        codecs.clone(),
        config.layout.maximum_extent_bytes,
        config.layout.maximum_root_bytes,
    )?;
    let (memberships, _) = ResultRangeReader::open(
        source(&artifact, MEMBERSHIPS_FILE)?,
        spec(FileKind::Memberships),
        codecs,
        config.layout.maximum_extent_bytes,
        config.layout.maximum_root_bytes,
    )?;
    validate_roots(&controls, &vertices, &topology, &scores, &memberships)?;
    let jobs = controls
        .metadata
        .jobs
        .iter()
        .cloned()
        .map(|job| (job.job_id.clone(), job))
        .collect();
    let watermark = artifact.manifest.body.seed.watermark;
    let resident_bytes = resident_bytes(&config, canonical_config, &controls)?;
    Ok(PagedGraphAnalyticsIndex {
        descriptor,
        config,
        controls,
        vertices,
        topology,
        scores,
        memberships,
        jobs,
        artifact: Arc::new(artifact),
        watermark,
        runtime: RwLock::new(RuntimeState {
            observed_head: watermark.delta_seq,
            stale_since: None,
        }),
        resident_bytes,
    })
}

pub(crate) fn open_memory(
    descriptor: &IndexDescriptor,
    config: &PagedAnalyticsConfig,
    canonical_config: &[u8],
    artifact: &ArtifactRangeSnapshot,
) -> Result<IndexMemoryEstimate> {
    let controls = open_controls(descriptor, config, artifact)?;
    Ok(IndexMemoryEstimate::retained(resident_bytes(
        config,
        canonical_config,
        &controls,
    )?))
}

impl PagedGraphAnalyticsIndex {
    fn runtime(&self) -> Result<RuntimeState> {
        self.runtime
            .read()
            .map(|value| *value)
            .map_err(|_| lock_error())
    }

    fn configured_job(&self, id: &str) -> Result<(&JobConfig, &JobControl)> {
        let configured = self
            .config
            .analytics
            .jobs
            .iter()
            .find(|job| job.id() == id)
            .ok_or_else(job_not_found)?;
        let control = self.jobs.get(id).ok_or_else(job_not_found)?;
        Ok((configured, control))
    }

    fn response_metadata(
        &self,
        configured: &JobConfig,
        control: &JobControl,
    ) -> Result<ExecutionMetadata> {
        Ok(ExecutionMetadata {
            algorithm: algorithm(configured),
            source_snapshot: CommitSeq(self.controls.metadata.source_snapshot),
            source_generation: cognivium_types::Generation(
                self.controls.metadata.source_generation,
            ),
            config_digest: control.config_digest.clone(),
            seed: configured_seed(configured),
            iterations: u32::try_from(control.iterations)
                .map_err(|_| corrupt("job iterations exceed u32"))?,
            converged: control.converged,
            approximate: control.approximate,
            processed_vertices: control.processed_vertices,
            processed_edges: control.processed_edges,
        })
    }

    fn total_rows(&self, configured: &JobConfig, query: &GraphAnalyticsQuery) -> Result<u64> {
        let root = match configured {
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => self.memberships.root(),
            _ => self.scores.root(),
        };
        let kind = match configured {
            JobConfig::Similarity { .. } => {
                crate::format_v2::results::root::ResultRowKind::Similarity
            }
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => {
                crate::format_v2::results::root::ResultRowKind::Membership
            }
            _ => crate::format_v2::results::root::ResultRowKind::VertexScore,
        };
        root.routes[root.route_range(&query.job_id, query.tenant.as_str(), kind)]
            .iter()
            .try_fold(0_u64, |total, route| {
                total
                    .checked_add(u64::from(route.record_count))
                    .ok_or_else(|| corrupt("query result row total overflows"))
            })
    }

    fn query_budget(
        &self,
        returned_row_bound: u32,
        requested_limit: u32,
    ) -> Result<(ResolvedReadBudget, u64)> {
        let result_pages = u64::from(returned_row_bound)
            .checked_add(2)
            .ok_or_else(|| limit_error("query result page bound overflows"))?;
        let vertex_records = u64::from(returned_row_bound)
            .checked_mul(2)
            .map(|value| value.max(1))
            .ok_or_else(|| limit_error("query identity bound overflows"))?;
        let page_bytes = u64::from(self.config.analytics.page_bytes);
        let vertex_pages = vertex_records;
        let decoded_result = result_pages
            .checked_mul(page_bytes)
            .ok_or_else(|| limit_error("query decoded result bytes overflow"))?;
        let decoded_vertices = vertex_pages
            .checked_mul(page_bytes)
            .ok_or_else(|| limit_error("query decoded vertex bytes overflow"))?;
        let backend = result_pages
            .checked_add(vertex_pages)
            .and_then(|pages| pages.checked_mul(u64::from(self.config.layout.maximum_extent_bytes)))
            .ok_or_else(|| limit_error("query backend byte plan overflows"))?;
        Ok((
            ResolvedReadBudget {
                results: ResultReadBudget {
                    maximum_pages: result_pages,
                    maximum_decoded_bytes: decoded_result,
                    maximum_decoded_rows: self.config.analytics.max_result_rows,
                    maximum_returned_rows: u64::from(requested_limit),
                },
                vertices: VertexReadBudget {
                    maximum_pages: vertex_pages,
                    maximum_decoded_bytes: decoded_vertices,
                    maximum_records: vertex_records,
                },
            },
            backend,
        ))
    }

    fn semantic_scrub_backend_bytes(&self) -> Result<u64> {
        let mut total = self.vertices.planned_data_backend_bytes()?;
        for bytes in [
            self.topology.planned_data_backend_bytes()?,
            self.scores.planned_data_backend_bytes()?,
            self.memberships.planned_data_backend_bytes()?,
        ] {
            total = total
                .checked_add(bytes)
                .ok_or_else(|| limit_error("semantic scrub backend byte plan overflows"))?;
        }
        Ok(total)
    }

    fn scrub_data_pages(&self, budget: &mut ResourceBudget) -> Result<(u64, u64)> {
        let mut checked_pages = 0_u64;
        let mut backend_bytes = 0_u64;
        budget.check_deadline()?;
        consume_scrub_receipt(
            self.vertices.verify_data_pages()?,
            budget,
            &mut checked_pages,
            &mut backend_bytes,
        )?;
        budget.check_deadline()?;
        consume_scrub_receipt(
            self.topology.verify_data_pages()?,
            budget,
            &mut checked_pages,
            &mut backend_bytes,
        )?;
        budget.check_deadline()?;
        consume_scrub_receipt(
            self.scores.verify_data_pages()?,
            budget,
            &mut checked_pages,
            &mut backend_bytes,
        )?;
        budget.check_deadline()?;
        consume_scrub_receipt(
            self.memberships.verify_data_pages()?,
            budget,
            &mut checked_pages,
            &mut backend_bytes,
        )?;
        let expected_pages = (self.vertices.root().routes.len() as u64)
            .checked_add(self.topology.root().routes.len() as u64)
            .and_then(|pages| pages.checked_add(self.scores.root().routes.len() as u64))
            .and_then(|pages| pages.checked_add(self.memberships.root().routes.len() as u64))
            .ok_or_else(|| corrupt("semantic scrub expected page count overflows"))?;
        if checked_pages != expected_pages {
            return Err(corrupt(
                "semantic scrub checked-page total differs from all data roots",
            ));
        }
        Ok((checked_pages, backend_bytes))
    }
}

fn consume_scrub_receipt(
    receipt: V2ReadReceipt,
    budget: &mut ResourceBudget,
    checked_pages: &mut u64,
    backend_bytes: &mut u64,
) -> Result<()> {
    budget.consume_io(receipt.range.backend_bytes)?;
    *checked_pages = checked_pages
        .checked_add(receipt.checked_pages)
        .ok_or_else(|| corrupt("semantic scrub page count overflows"))?;
    *backend_bytes = backend_bytes
        .checked_add(receipt.range.backend_bytes)
        .ok_or_else(|| corrupt("semantic scrub backend bytes overflow"))?;
    Ok(())
}

impl Index for PagedGraphAnalyticsIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let observed = self
            .runtime
            .read()
            .map_or(self.watermark.delta_seq, |value| value.observed_head);
        IndexWatermark {
            delta_seq: observed,
            ..self.watermark
        }
    }

    fn search(&self, _query: &IndexQuery, _budget: &mut ResourceBudget) -> Result<CandidateSet> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "graph analytics provider uses the typed graph_analytics operation",
        ))
    }

    fn graph_analytics(
        &self,
        query: &GraphAnalyticsQuery,
        budget: &mut ResourceBudget,
    ) -> Result<GraphAnalyticsResponse> {
        if query.job_id.is_empty()
            || query.limit == 0
            || query.limit > self.config.analytics.max_query_rows
        {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_QUERY",
                "job ID or page limit is invalid",
            ));
        }
        let runtime = self.runtime()?;
        if let Some(stale_since) = runtime.stale_since {
            return Err(StableError::new(
                "GRAPH_ANALYTICS_STALE",
                format!(
                    "analytics generation became stale at commit {}",
                    stale_since.0
                ),
            ));
        }
        let (configured, control) = self.configured_job(&query.job_id)?;
        let snapshot = CommitSeq(self.controls.metadata.source_snapshot);
        if query
            .expected_source_snapshot
            .is_some_and(|expected| expected != snapshot)
        {
            return Err(StableError::new(
                "GRAPH_ANALYTICS_SNAPSHOT_MISMATCH",
                "analytics job source snapshot differs from the requested snapshot",
            ));
        }
        let total_rows = self.total_rows(configured, query)?;
        if query.offset > total_rows {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_QUERY",
                "query offset is beyond the result set",
            ));
        }
        if query.offset == total_rows {
            return Ok(GraphAnalyticsResponse {
                result_generation: self.descriptor.generation,
                metadata: self.response_metadata(configured, control)?,
                rows: Vec::new(),
                next_offset: None,
                stale: false,
            });
        }
        let returned_row_bound =
            u32::try_from(u64::from(query.limit).min(total_rows.saturating_sub(query.offset)))
                .map_err(|_| limit_error("query returned-row bound exceeds u32"))?;
        let (read_budget, maximum_io) = self.query_budget(returned_row_bound, query.limit)?;
        budget.consume_candidates(query.limit as usize)?;
        budget.ensure_io(maximum_io)?;
        let reader = match configured {
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => {
                ResolvedResultReader::new(&self.memberships, &self.vertices)
            }
            _ => ResolvedResultReader::new(&self.scores, &self.vertices),
        };
        let window = match configured {
            JobConfig::Similarity { .. } => reader.read_similarities(
                &query.job_id,
                query.tenant.as_str(),
                query.offset,
                u64::from(query.limit),
                read_budget,
            )?,
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => reader.read_memberships(
                &query.job_id,
                query.tenant.as_str(),
                query.offset,
                u64::from(query.limit),
                read_budget,
            )?,
            _ => reader.read_scores(
                &query.job_id,
                query.tenant.as_str(),
                query.offset,
                u64::from(query.limit),
                read_budget,
            )?,
        };
        let actual_io = window
            .receipt
            .results
            .file
            .range
            .backend_bytes
            .checked_add(window.receipt.vertices.file.range.backend_bytes)
            .ok_or_else(|| limit_error("query actual backend bytes overflow"))?;
        budget.consume_io(actual_io)?;
        Ok(GraphAnalyticsResponse {
            result_generation: self.descriptor.generation,
            metadata: self.response_metadata(configured, control)?,
            rows: window.rows,
            next_offset: window.next_offset,
            stale: false,
        })
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        Ok(IndexStatistics {
            entries: self.controls.metadata.vertices,
            bytes: self.artifact.manifest.body.total_bytes,
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        validate_roots(
            &self.controls,
            &self.vertices,
            &self.topology,
            &self.scores,
            &self.memberships,
        )
    }

    fn stale_since(&self) -> Option<CommitSeq> {
        self.runtime.read().ok().and_then(|state| state.stale_since)
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        let semantic_plan = self.semantic_scrub_backend_bytes()?;
        let complete_plan = self
            .artifact
            .manifest
            .body
            .total_bytes
            .checked_add(semantic_plan)
            .ok_or_else(|| limit_error("full semantic scrub I/O plan overflows"))?;
        budget.ensure_io(complete_plan)?;
        let report = scrub_range_artifact(
            &self.artifact,
            budget,
            self.config.layout.maximum_extent_bytes as usize,
        )?;
        self.verify()?;
        let (_, semantic_backend_bytes) = self.scrub_data_pages(budget)?;
        if semantic_backend_bytes != semantic_plan {
            return Err(corrupt(
                "semantic scrub backend reads differ from their frozen extent plan",
            ));
        }
        let pages = self
            .controls
            .metadata
            .files
            .values()
            .try_fold(0_u64, |total, file| {
                total
                    .checked_add(file.pages)
                    .ok_or_else(|| corrupt("scrub page count overflows"))
            })?;
        Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::FullArtifact,
            checked_files: report.checked_files,
            checked_entries: self.controls.metadata.vertices,
            checked_pages: pages,
            checked_bytes: report.checked_bytes,
        })
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes)
    }
}

impl MutableIndex for PagedGraphAnalyticsIndex {
    fn apply_memory(&self, _deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        Ok(IndexMemoryEstimate::retained(self.resident_bytes))
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut runtime = self.runtime.write().map_err(|_| lock_error())?;
        for delta in deltas {
            if delta.commit_seq < runtime.observed_head {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "analytics watermark moved backwards",
                ));
            }
            runtime.observed_head = runtime.observed_head.max(delta.commit_seq);
            if delta.operation != DeltaOperation::Noop {
                runtime.stale_since.get_or_insert(delta.commit_seq);
            }
        }
        Ok(IndexWatermark {
            delta_seq: runtime.observed_head,
            ..self.watermark
        })
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

fn validate_roots(
    controls: &ControlOpenReceipt,
    vertices: &VertexRangeReader,
    topology: &TopologyRangeReader,
    scores: &ResultRangeReader,
    memberships: &ResultRangeReader,
) -> Result<()> {
    let metadata = &controls.metadata;
    if vertices.root().vertices != metadata.vertices
        || topology.root().vertices != metadata.vertices
        || topology.root().edges != metadata.edges
        || scores.root().vertices != metadata.vertices
        || memberships.root().vertices != metadata.vertices
        || result_rows(scores)?
            .checked_add(result_rows(memberships)?)
            .is_none_or(|rows| rows != metadata.result_rows)
    {
        return Err(corrupt("graph v2 roots disagree with metadata totals"));
    }
    Ok(())
}

fn result_rows(reader: &ResultRangeReader) -> Result<u64> {
    reader.root().routes.iter().try_fold(0_u64, |total, route| {
        total
            .checked_add(u64::from(route.record_count))
            .ok_or_else(|| corrupt("result root row total overflows"))
    })
}

fn resident_bytes(
    config: &PagedAnalyticsConfig,
    canonical_config: &[u8],
    controls: &ControlOpenReceipt,
) -> Result<u64> {
    let roots = controls
        .metadata
        .files
        .values()
        .try_fold(0_u64, |total, file| {
            total
                .checked_add(file.root_bytes)
                .ok_or_else(|| limit_error("resident root bytes overflow"))
        })?;
    let jobs = (controls.metadata.jobs.len() as u64)
        .checked_mul(512)
        .ok_or_else(|| limit_error("resident job control bytes overflow"))?;
    roots
        .checked_add(controls.checked_bytes)
        .and_then(|bytes| bytes.checked_add(canonical_config.len() as u64))
        .and_then(|bytes| bytes.checked_add(jobs))
        .and_then(|bytes| bytes.checked_add(u64::from(config.analytics.page_bytes) * 4))
        .ok_or_else(|| limit_error("resident graph range memory overflows"))
}

fn source(
    artifact: &ArtifactRangeSnapshot,
    name: &str,
) -> Result<Arc<dyn cognivium_index_api::ArtifactByteSource>> {
    artifact
        .files
        .get(name)
        .map(|file| file.source.clone())
        .ok_or_else(|| corrupt("graph v2 data file is absent"))
}

fn job_not_found() -> StableError {
    StableError::new("GRAPH_ANALYTICS_JOB_NOT_FOUND", "analytics job is absent")
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_V2_OPEN_CORRUPT", message)
}

fn limit_error(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "graph analytics runtime lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io;
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest};
    use cognivium_index_api::{
        ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactKey, ArtifactManifest,
        ArtifactManifestBody, ArtifactManifestSeed, ArtifactRangeFile, CapabilitySet,
        ConsistencyCapability, FormatVersion, IndexProvider, QueryCapability, descriptor_digest,
    };
    use cognivium_types::{Domain, Generation, IndexId, ProviderId, TenantId};

    use super::*;
    use crate::external::final_control::{
        ArtifactMetadataV2, ChecksumManifestV2, FinalFileControl, JobControl,
    };
    use crate::format_v2::file::{
        DecodedPage, DecodedPageSource, DecodedPageSourceFactory, V2FileEmitter, V2FileReader,
    };
    use crate::format_v2::page::PageKind;
    use crate::format_v2::results::root::{
        ResultFileKind, ResultRoot, encode_root as encode_result_root,
    };
    use crate::format_v2::topology::{TopologyRoot, encode_root as encode_topology_root};
    use crate::format_v2::vertices::{VertexRoot, encode_root as encode_vertex_root};
    use crate::paged::{PagedGraphAnalyticsIndexProvider, parse_paged};

    #[derive(Debug, Clone)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct RootFactory(Vec<u8>);

    #[derive(Debug)]
    struct RootSource(Option<Vec<u8>>);

    impl DecodedPageSourceFactory for RootFactory {
        fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
            Ok(Box::new(RootSource(Some(self.0.clone()))))
        }
    }

    impl DecodedPageSource for RootSource {
        fn next_page(&mut self) -> Result<Option<DecodedPage>> {
            Ok(self.0.take().map(|payload| DecodedPage {
                kind: PageKind::Root,
                record_count: 0,
                first_fence: [0; 32],
                last_fence: [0; 32],
                payload,
            }))
        }
    }

    fn descriptor(config_digest: Digest) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("claim-graph-analytics").unwrap(),
            provider: ProviderId::parse("builtin.graph.analytics.paged").unwrap(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(2),
            config_digest,
        }
    }

    fn root_bytes(kind: FileKind, maximum_root_bytes: u32) -> Vec<u8> {
        match kind {
            FileKind::Vertices => encode_vertex_root(
                &VertexRoot {
                    vertices: 0,
                    routes: Vec::new(),
                },
                maximum_root_bytes,
            )
            .unwrap(),
            FileKind::Topology => encode_topology_root(
                &TopologyRoot {
                    vertices: 0,
                    edges: 0,
                    routes: Vec::new(),
                },
                maximum_root_bytes,
            )
            .unwrap(),
            FileKind::Scores | FileKind::Memberships => encode_result_root(
                &ResultRoot {
                    file: if kind == FileKind::Scores {
                        ResultFileKind::Scores
                    } else {
                        ResultFileKind::Memberships
                    },
                    vertices: 0,
                    routes: Vec::new(),
                },
                maximum_root_bytes,
            )
            .unwrap(),
            FileKind::WeightedLevel => unreachable!(),
        }
    }

    fn data_file(
        name: &str,
        kind: FileKind,
        config: &PagedAnalyticsConfig,
        config_digest: [u8; 32],
    ) -> (Vec<u8>, FinalFileControl) {
        let spec = FileSpec {
            kind,
            page_payload_bytes: config.analytics.page_bytes,
            default_codec: config.analytics.codec.key(),
            snapshot: 0,
            config_digest,
        };
        let mut emitter = V2FileEmitter::new(
            spec,
            Box::new(RootFactory(root_bytes(
                kind,
                config.layout.maximum_root_bytes,
            ))),
            PageCodecRuntime::isolated_with_builtins(),
        )
        .unwrap();
        let plan = emitter.plan();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let file = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        let reader = V2FileReader::open(Arc::new(Bytes(bytes.clone())), spec).unwrap();
        let control =
            FinalFileControl::from_readback(name, &file, plan, reader.footer.content_digest)
                .unwrap();
        (bytes, control)
    }

    fn output_file(job: &JobConfig) -> &'static str {
        match job {
            JobConfig::WeaklyConnectedComponents { .. }
            | JobConfig::Louvain { .. }
            | JobConfig::Leiden { .. } => MEMBERSHIPS_FILE,
            _ => SCORES_FILE,
        }
    }

    fn fixture() -> (
        PagedGraphAnalyticsIndexProvider,
        Vec<u8>,
        IndexDescriptor,
        ArtifactRangeSnapshot,
    ) {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let canonical = provider.normalize_config(b"{}").unwrap();
        let (config, _, digest) = parse_paged(&canonical).unwrap();
        let descriptor = descriptor(digest);
        let binary_digest = *blake3::hash(&canonical).as_bytes();
        let values = [
            (VERTICES_FILE, FileKind::Vertices),
            (TOPOLOGY_FILE, FileKind::Topology),
            (SCORES_FILE, FileKind::Scores),
            (MEMBERSHIPS_FILE, FileKind::Memberships),
        ]
        .into_iter()
        .map(|(name, kind)| {
            let (bytes, control) = data_file(name, kind, &config, binary_digest);
            (name.to_owned(), (bytes, control))
        })
        .collect::<BTreeMap<_, _>>();
        let controls = values
            .iter()
            .map(|(name, (_, control))| (name.clone(), control.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut configured = config.analytics.jobs.iter().collect::<Vec<_>>();
        configured.sort_unstable_by(|left, right| {
            left.id()
                .len()
                .cmp(&right.id().len())
                .then_with(|| left.id().as_bytes().cmp(right.id().as_bytes()))
        });
        let jobs = configured
            .into_iter()
            .map(|job| JobControl {
                job_id: job.id().to_owned(),
                algorithm: algorithm(job).id.as_str().to_owned(),
                config_digest: Digest::blake3(&serde_json::to_vec(job).unwrap()),
                output_file: output_file(job).to_owned(),
                output_rows: 0,
                iterations: 1,
                converged: true,
                approximate: false,
                processed_vertices: 0,
                processed_edges: 0,
                graph_io_units: 0,
                graph_decoded_bytes: 0,
                graph_decoded_edges: 0,
                scratch_peak_bytes: 0,
                levels: 0,
                initial_runs: 0,
                merge_passes: 0,
            })
            .collect();
        let metadata = ArtifactMetadataV2 {
            schema: 1,
            format: descriptor.format,
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            source_generation: config.analytics.source_generation,
            source_snapshot: 0,
            projection_digest: None,
            vertices: 0,
            edges: 0,
            result_rows: 0,
            topology_proof_digest: Digest::blake3(b"empty-proof"),
            files: controls.clone(),
            jobs,
        };
        let metadata_bytes = metadata.encode().unwrap();
        let mut inventory = values
            .iter()
            .map(|(name, (bytes, _))| {
                (
                    name.clone(),
                    ArtifactFile {
                        bytes: bytes.len() as u64,
                        digest: Digest::blake3(bytes),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        inventory.insert(
            crate::META_FILE.to_owned(),
            ArtifactFile {
                bytes: metadata_bytes.len() as u64,
                digest: Digest::blake3(&metadata_bytes),
            },
        );
        let checksums = ChecksumManifestV2::new(
            0,
            descriptor.config_digest.clone(),
            metadata.topology_proof_digest.clone(),
            inventory,
            &controls,
        )
        .unwrap();
        let checksums_bytes = checksums.encode().unwrap();
        let mut bytes = values
            .into_iter()
            .map(|(name, (bytes, _))| (name, bytes))
            .collect::<BTreeMap<_, _>>();
        bytes.insert(crate::META_FILE.to_owned(), metadata_bytes);
        bytes.insert(crate::CHECKSUMS_FILE.to_owned(), checksums_bytes);
        let files = bytes
            .into_iter()
            .map(|(name, bytes)| {
                let metadata = ArtifactFile {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(&bytes),
                };
                (
                    name,
                    ArtifactRangeFile::new(metadata, Arc::new(Bytes(bytes))),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let manifest_files = files
            .iter()
            .map(|(name, file)| (name.clone(), file.metadata.clone()))
            .collect::<BTreeMap<_, _>>();
        let watermark = IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(0),
            schema_generation: descriptor.generation,
            policy_generation: descriptor.generation,
        };
        let body = ArtifactManifestBody {
            seed: ArtifactManifestSeed {
                format: descriptor.format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            total_bytes: manifest_files.values().map(|file| file.bytes).sum(),
            files: manifest_files,
        };
        let manifest = ArtifactManifest {
            manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
            body,
        };
        (
            provider,
            canonical,
            descriptor,
            ArtifactRangeSnapshot::new(manifest, files),
        )
    }

    #[test]
    fn provider_root_opens_queries_and_scrubs_without_eager_data_decode() {
        let (provider, canonical, descriptor, artifact) = fixture();
        let estimate = provider
            .open_range_memory(&descriptor, &canonical, &artifact)
            .unwrap();
        let index = provider
            .open_range(descriptor, &canonical, artifact)
            .unwrap();
        assert_eq!(
            index.resident_memory_bytes().unwrap(),
            estimate.retained_bytes
        );
        let mut query_budget = ResourceBudget::new(10, 0, Deadline::after(Duration::from_secs(1)));
        let response = index
            .graph_analytics(
                &GraphAnalyticsQuery {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    job_id: "pagerank".to_owned(),
                    offset: 0,
                    limit: 10,
                    expected_source_snapshot: Some(CommitSeq(0)),
                },
                &mut query_budget,
            )
            .unwrap();
        assert!(response.rows.is_empty());
        assert_eq!(response.next_offset, None);

        let bytes = index.statistics().unwrap().bytes;
        let mut scrub_budget =
            ResourceBudget::new(1, bytes, Deadline::after(Duration::from_secs(1)));
        let scrub = index.scrub(&mut scrub_budget).unwrap();
        assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
        assert_eq!(scrub.checked_files, 6);
        assert_eq!(scrub.checked_bytes, bytes);
    }

    #[test]
    fn full_semantic_scrub_preflights_exact_io_plan_before_reads() {
        let (_, canonical, descriptor, artifact) = fixture();
        let (config, _, _) = parse_paged(&canonical).unwrap();
        let artifact_bytes = artifact.manifest.body.total_bytes;
        let index = open_index(descriptor, config, &canonical, artifact).unwrap();
        let required = artifact_bytes
            .checked_add(index.semantic_scrub_backend_bytes().unwrap())
            .unwrap();
        let mut rejected =
            ResourceBudget::new(1, required - 1, Deadline::after(Duration::from_secs(1)));
        let remaining = rejected.remaining_io_bytes();
        assert_eq!(
            index.scrub(&mut rejected).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(rejected.remaining_io_bytes(), remaining);

        let mut admitted =
            ResourceBudget::new(1, required, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            index.scrub(&mut admitted).unwrap().depth,
            IndexIntegrityDepth::FullArtifact
        );
        assert_eq!(admitted.remaining_io_bytes(), 0);
    }
}
