use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    AnalyzerLimits, AnalyzerRegistry, ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile,
    ArtifactFileEmitter, ArtifactKey, ArtifactManifestSeed, ArtifactOpenMode, ArtifactStore,
    CapabilitySet, DeltaOperation, ExternalBuildPlan, ExternalBuildProfiler,
    ExternalBuildProjection, ExternalBuildSourceShape, ExternalIndexBuildOutput,
    ExternalIndexBuilder, FormatVersion, FullTextMode, IndexBuildMode, IndexBuilder, IndexDelta,
    IndexDeltaSource, IndexDescriptor, IndexProvider, IndexQuery, IndexWatermark, MutableIndex,
    ScratchArtifact, ScratchId, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25_core::Bm25Config;
use cognivium_index_bm25_paged::{
    BuildStageMetricsSnapshot, PagedFullTextBuildMetricsSnapshot, PagedFullTextCompression,
    PagedFullTextConfig, PagedFullTextIndexProvider, PagedFullTextResources,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

const DOCUMENTS: usize = 1_000;
const RUNTIME_BYTES: usize = 512 * 1024 * 1024;
const QUERY_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
enum MatrixCase {
    Source { fail_at: usize, after_spill: bool },
    Workspace(FaultPoint),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultPoint {
    None,
    ScratchWrite(usize),
    ScratchMidWrite,
    ScratchReadError,
    ScratchCorrupt,
    ScratchOpen,
    ScratchRemove,
    FinalWrite(&'static str),
    FinalMidWrite,
    PanicScratch,
}

#[derive(Debug)]
struct FaultState {
    point: FaultPoint,
    scratch_writes: AtomicUsize,
    scratch_opens: AtomicUsize,
    scratch_removes: AtomicUsize,
    final_writes: AtomicUsize,
    byte_fault_fired: AtomicBool,
}

impl FaultState {
    fn new(point: FaultPoint) -> Self {
        Self {
            point,
            scratch_writes: AtomicUsize::new(0),
            scratch_opens: AtomicUsize::new(0),
            scratch_removes: AtomicUsize::new(0),
            final_writes: AtomicUsize::new(0),
            byte_fault_fired: AtomicBool::new(false),
        }
    }

    fn injected(message: &str) -> StableError {
        StableError::new("PAGED_FULLTEXT_FAULT_INJECTED", message)
    }
}

#[derive(Debug)]
struct FaultProvider {
    inner: Arc<PagedFullTextIndexProvider>,
    state: Arc<FaultState>,
}

impl IndexProvider for FaultProvider {
    fn provider_id(&self) -> ProviderId {
        self.inner.provider_id()
    }

    fn capabilities(&self) -> CapabilitySet {
        self.inner.capabilities()
    }

    fn build_mode(&self) -> IndexBuildMode {
        self.inner.build_mode()
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        self.inner.artifact_open_mode()
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        self.inner.validate(config)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.inner.create(descriptor, normalized_config)
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        self.inner
            .external_build_plan(descriptor, normalized_config, source)
    }

    fn create_external_profiler(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        self.inner
            .create_external_profiler(descriptor, normalized_config)
    }

    fn external_build_plan_with_projection(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<ExternalBuildPlan> {
        self.inner.external_build_plan_with_projection(
            descriptor,
            normalized_config,
            source,
            projection,
        )
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        Ok(Box::new(FaultBuilder {
            inner: self
                .inner
                .create_external(descriptor, normalized_config, plan)?,
            state: self.state.clone(),
        }))
    }
}

#[derive(Debug)]
struct FaultBuilder {
    inner: Box<dyn ExternalIndexBuilder>,
    state: Arc<FaultState>,
}

impl ExternalIndexBuilder for FaultBuilder {
    fn build(
        self: Box<Self>,
        watermark: cognivium_index_api::IndexWatermark,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let Self { inner, state } = *self;
        let mut workspace = FaultWorkspace {
            inner: workspace,
            state,
        };
        inner.build(watermark, source, &mut workspace)
    }
}

struct FaultWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    state: Arc<FaultState>,
}

impl std::fmt::Debug for FaultWorkspace<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FaultWorkspace")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl ArtifactBuildWorkspace for FaultWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let call = self.state.scratch_writes.fetch_add(1, Ordering::Relaxed) + 1;
        match self.state.point {
            FaultPoint::ScratchWrite(target) if call == target => {
                return Err(FaultState::injected("scratch write"));
            }
            FaultPoint::PanicScratch if call == 1 => panic!("injected scratch unwind"),
            FaultPoint::ScratchMidWrite if call == 1 => {
                let mut emitter = PartialFailureEmitter::new(emitter);
                return self.inner.write_scratch(&mut emitter);
            }
            _ => {}
        }
        let artifact = self.inner.write_scratch(emitter)?;
        Ok(self.wrap_scratch(artifact))
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        self.state.scratch_opens.fetch_add(1, Ordering::Relaxed);
        if self.state.point == FaultPoint::ScratchOpen {
            return Err(FaultState::injected("scratch reopen"));
        }
        Ok(self.wrap_scratch(self.inner.open_scratch(id)?))
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.state.scratch_removes.fetch_add(1, Ordering::Relaxed);
        if self.state.point == FaultPoint::ScratchRemove {
            return Err(FaultState::injected("scratch retire"));
        }
        self.inner.remove_scratch(id)
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        self.state.final_writes.fetch_add(1, Ordering::Relaxed);
        if matches!(self.state.point, FaultPoint::FinalWrite(target) if target == name) {
            return Err(FaultState::injected("final write"));
        }
        if self.state.point == FaultPoint::FinalMidWrite && name == "fulltext.data.bin" {
            let mut emitter = PartialFailureEmitter::new(emitter);
            return self.inner.write_final(name, &mut emitter);
        }
        self.inner.write_final(name, emitter)
    }
}

impl FaultWorkspace<'_> {
    fn wrap_scratch(&self, mut artifact: ScratchArtifact) -> ScratchArtifact {
        if matches!(
            self.state.point,
            FaultPoint::ScratchReadError | FaultPoint::ScratchCorrupt
        ) {
            artifact.source = Arc::new(FaultByteSource {
                inner: artifact.source,
                state: self.state.clone(),
            });
        }
        artifact
    }
}

#[derive(Debug)]
struct FaultByteSource {
    inner: Arc<dyn ArtifactByteSource>,
    state: Arc<FaultState>,
}

impl ArtifactByteSource for FaultByteSource {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        if self.state.byte_fault_fired.swap(true, Ordering::Relaxed) {
            return self.inner.read_exact_at(offset, output);
        }
        match self.state.point {
            FaultPoint::ScratchReadError => {
                if !output.is_empty() {
                    output[0] = 0;
                }
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "injected scratch short read",
                ))
            }
            FaultPoint::ScratchCorrupt => {
                self.inner.read_exact_at(offset, output)?;
                if let Some(first) = output.first_mut() {
                    *first ^= 0x80;
                }
                Ok(())
            }
            _ => self.inner.read_exact_at(offset, output),
        }
    }

    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }
}

struct PartialFailureEmitter<'a> {
    inner: &'a mut dyn ArtifactFileEmitter,
    fail_after: usize,
}

impl<'a> PartialFailureEmitter<'a> {
    fn new(inner: &'a mut dyn ArtifactFileEmitter) -> Self {
        let fail_after = usize::try_from(inner.maximum_bytes().min(64))
            .unwrap_or(64)
            .max(1);
        Self { inner, fail_after }
    }
}

impl std::fmt::Debug for PartialFailureEmitter<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PartialFailureEmitter")
            .field("maximum_bytes", &self.inner.maximum_bytes())
            .field("fail_after", &self.fail_after)
            .finish()
    }
}

impl ArtifactFileEmitter for PartialFailureEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.inner.maximum_bytes()
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        let mut output = FailAfterWriter {
            inner: output,
            remaining: self.fail_after,
        };
        self.inner.emit(&mut output)
    }
}

struct FailAfterWriter<'a> {
    inner: &'a mut dyn Write,
    remaining: usize,
}

impl Write for FailAfterWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "injected partial emitter failure",
            ));
        }
        let accepted = bytes.len().min(self.remaining);
        self.inner.write_all(&bytes[..accepted])?;
        self.remaining -= accepted;
        Ok(accepted)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    projection: ExternalBuildProjection,
    values: std::vec::IntoIter<IndexDelta>,
}

impl GeneratedSource {
    fn new(
        values: Vec<IndexDelta>,
        provider: &PagedFullTextIndexProvider,
        descriptor: &IndexDescriptor,
        normalized: &[u8],
    ) -> Self {
        let mut profiler = provider
            .create_external_profiler(descriptor, normalized)
            .unwrap()
            .unwrap();
        let mut bytes = 0_u64;
        let mut record_bytes = 0_u64;
        let mut text_bytes = 0_u64;
        for value in &values {
            profiler.observe(value).unwrap();
            let current = index_delta_memory_bytes(value).unwrap();
            bytes = bytes.checked_add(current).unwrap();
            record_bytes = record_bytes.max(current);
            text_bytes = text_bytes.max(
                value
                    .text
                    .as_ref()
                    .map_or(0, |text| u64::try_from(text.len()).unwrap()),
            );
        }
        let shape = ExternalBuildSourceShape {
            snapshot: CommitSeq(values.len() as u64),
            maximum_records: values.len() as u64,
            maximum_input_bytes: bytes,
            maximum_record_bytes: record_bytes,
            maximum_text_bytes: text_bytes,
        }
        .validate()
        .unwrap();
        Self {
            projection: profiler.finish(shape).unwrap(),
            shape,
            values: values.into_iter(),
        }
    }
}

impl IndexDeltaSource for GeneratedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        Some(&self.projection)
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

#[derive(Debug)]
struct FailingSource {
    inner: GeneratedSource,
    fail_at: usize,
    calls: usize,
}

impl IndexDeltaSource for FailingSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.inner.shape()
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.inner.projection()
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        if self.calls == self.fail_at {
            self.calls += 1;
            return Err(FaultState::injected("source read"));
        }
        self.calls += 1;
        self.inner.next()
    }
}

#[test]
fn real_external_builder_failure_matrix_preserves_old_generation_and_resources() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let (provider, normalized) = provider();
    let provider = Arc::new(provider);
    let artifact_root = root.path().join("artifacts");
    let device = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(&artifact_root, device.clone()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);

    let baseline_descriptor = descriptor(&provider, &normalized, 1);
    let mut baseline_source = source(&provider, &baseline_descriptor, &normalized);
    let baseline = runtime
        .build_external_and_publish(
            provider.as_ref(),
            baseline_descriptor.clone(),
            &normalized,
            &store,
            seed(&baseline_descriptor, baseline_source.shape()),
            &mut baseline_source,
        )
        .unwrap();
    assert!(baseline.output.receipt.spill_runs >= 2);
    let baseline_digest = query_digest(
        &runtime,
        provider.as_ref(),
        &store,
        &baseline_descriptor,
        &normalized,
        &baseline.manifest.manifest_digest,
    );
    let successful = runtime.snapshot().external_build;
    assert_eq!(successful.successful_builds, 1);
    let healthy_metrics = provider.metrics_snapshot().external_build;
    assert_healthy_build_metrics(healthy_metrics, 1, 0);

    let cases = [
        MatrixCase::Source {
            fail_at: 0,
            after_spill: false,
        },
        MatrixCase::Source {
            fail_at: 900,
            after_spill: true,
        },
        MatrixCase::Workspace(FaultPoint::ScratchWrite(1)),
        MatrixCase::Workspace(FaultPoint::ScratchWrite(2)),
        MatrixCase::Workspace(FaultPoint::ScratchMidWrite),
        MatrixCase::Workspace(FaultPoint::ScratchReadError),
        MatrixCase::Workspace(FaultPoint::ScratchCorrupt),
        MatrixCase::Workspace(FaultPoint::ScratchOpen),
        MatrixCase::Workspace(FaultPoint::ScratchRemove),
        MatrixCase::Workspace(FaultPoint::FinalWrite("fulltext.data.bin")),
        MatrixCase::Workspace(FaultPoint::FinalWrite("fulltext.directory.bin")),
        MatrixCase::Workspace(FaultPoint::FinalWrite("fulltext.meta.json")),
        MatrixCase::Workspace(FaultPoint::FinalMidWrite),
    ];

    for (ordinal, case) in cases.into_iter().enumerate() {
        let generation = ordinal as u64 + 10;
        let descriptor = descriptor(&provider, &normalized, generation);
        let point = match case {
            MatrixCase::Source { .. } => FaultPoint::None,
            MatrixCase::Workspace(point) => point,
        };
        let state = Arc::new(FaultState::new(point));
        let decorated = FaultProvider {
            inner: provider.clone(),
            state: state.clone(),
        };
        let generated = source(&provider, &descriptor, &normalized);
        let mut source: Box<dyn IndexDeltaSource> = match case {
            MatrixCase::Source { fail_at, .. } => Box::new(FailingSource {
                inner: generated,
                fail_at,
                calls: 0,
            }),
            MatrixCase::Workspace(_) => Box::new(generated),
        };
        let before = runtime.snapshot();
        let build_metrics_before = provider.metrics_snapshot().external_build;
        let error = runtime
            .build_external_and_publish(
                &decorated,
                descriptor.clone(),
                &normalized,
                &store,
                seed(&descriptor, source.shape()),
                source.as_mut(),
            )
            .unwrap_err();
        assert!(!error.code.is_empty(), "case {case:?}");
        assert_failed_build_metrics(
            build_metrics_before,
            provider.metrics_snapshot().external_build,
        );
        if matches!(
            case,
            MatrixCase::Source {
                after_spill: true,
                ..
            }
        ) {
            assert!(state.scratch_writes.load(Ordering::Relaxed) > 0);
        }
        assert_failed_generation(
            &runtime,
            &store,
            &device,
            &artifact_root,
            &descriptor,
            before.external_build_rejections + 1,
            successful,
        );
        assert_eq!(
            query_digest(
                &runtime,
                provider.as_ref(),
                &store,
                &baseline_descriptor,
                &normalized,
                &baseline.manifest.manifest_digest,
            ),
            baseline_digest,
            "case {case:?} changed the old generation"
        );
    }

    let panic_descriptor = descriptor(&provider, &normalized, 90);
    let panic_state = Arc::new(FaultState::new(FaultPoint::PanicScratch));
    let panic_provider = FaultProvider {
        inner: provider.clone(),
        state: panic_state,
    };
    let mut panic_source = source(&provider, &panic_descriptor, &normalized);
    let panic_metrics_before = provider.metrics_snapshot().external_build;
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = runtime.build_external_and_publish(
            &panic_provider,
            panic_descriptor.clone(),
            &normalized,
            &store,
            seed(&panic_descriptor, panic_source.shape()),
            &mut panic_source,
        );
    }));
    assert!(panic.is_err());
    let panic_metrics_after = provider.metrics_snapshot().external_build;
    assert_eq!(
        panic_metrics_after.total.attempts,
        panic_metrics_before.total.attempts + 1
    );
    assert_eq!(
        panic_metrics_after.total.completions,
        panic_metrics_before.total.completions
    );
    assert_eq!(
        panic_metrics_after.total.failures,
        panic_metrics_before.total.failures
    );
    assert_failed_generation(
        &runtime,
        &store,
        &device,
        &artifact_root,
        &panic_descriptor,
        runtime.snapshot().external_build_rejections,
        successful,
    );
    assert_eq!(
        query_digest(
            &runtime,
            provider.as_ref(),
            &store,
            &baseline_descriptor,
            &normalized,
            &baseline.manifest.manifest_digest,
        ),
        baseline_digest
    );

    let recovery_descriptor = descriptor(&provider, &normalized, 100);
    let mut recovery_source = source(&provider, &recovery_descriptor, &normalized);
    let recovery = runtime
        .build_external_and_publish(
            provider.as_ref(),
            recovery_descriptor.clone(),
            &normalized,
            &store,
            seed(&recovery_descriptor, recovery_source.shape()),
            &mut recovery_source,
        )
        .unwrap();
    assert_eq!(
        query_digest(
            &runtime,
            provider.as_ref(),
            &store,
            &recovery_descriptor,
            &normalized,
            &recovery.manifest.manifest_digest,
        ),
        baseline_digest
    );
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_eq!(runtime.snapshot().external_build.successful_builds, 2);
    assert_healthy_build_metrics(provider.metrics_snapshot().external_build, 2, 1);
    assert_eq!(provider.query_memory_snapshot().memory.used, 0);
    assert_eq!(device.snapshot().unwrap().capacity.reserved_bytes, 0);
}

fn assert_healthy_build_metrics(
    metrics: PagedFullTextBuildMetricsSnapshot,
    completions: u64,
    unwound_attempts: u64,
) {
    assert_eq!(metrics.total.completions, completions);
    assert_eq!(
        metrics.total.failures + completions + unwound_attempts,
        metrics.total.attempts
    );
    let stages = build_stages(metrics);
    for stage in stages {
        assert!(stage.attempts >= completions);
        assert!(stage.completions >= completions);
        assert!(stage.elapsed_micros_total >= stage.completions + stage.failures);
        assert!(stage.elapsed_micros_max >= 1);
    }
    let recorded_stage_micros = stages
        .into_iter()
        .map(|stage| stage.elapsed_micros_total)
        .sum::<u64>();
    let rounding_allowance = stages
        .into_iter()
        .map(|stage| stage.completions + stage.failures)
        .sum::<u64>();
    assert!(
        recorded_stage_micros
            <= metrics
                .total
                .elapsed_micros_total
                .saturating_add(rounding_allowance)
    );
}

fn assert_failed_build_metrics(
    before: PagedFullTextBuildMetricsSnapshot,
    after: PagedFullTextBuildMetricsSnapshot,
) {
    assert_eq!(after.total.attempts, before.total.attempts + 1);
    assert_eq!(after.total.completions, before.total.completions);
    assert_eq!(after.total.failures, before.total.failures + 1);
    assert!(
        stage_failures(after) > stage_failures(before),
        "ordinary provider error was not attributed to a build stage"
    );
}

fn stage_failures(metrics: PagedFullTextBuildMetricsSnapshot) -> u64 {
    build_stages(metrics)
        .into_iter()
        .map(|stage| stage.failures)
        .sum()
}

fn build_stages(metrics: PagedFullTextBuildMetricsSnapshot) -> [BuildStageMetricsSnapshot; 6] {
    [
        metrics.plan_revalidation,
        metrics.source_spill,
        metrics.source_merge,
        metrics.directory_layout,
        metrics.directory_merge,
        metrics.final_emit_verify_retire,
    ]
}

fn assert_failed_generation(
    runtime: &IndexMemoryRuntime,
    store: &LocalArtifactStore,
    device: &DeviceIoGovernor,
    artifact_root: &std::path::Path,
    descriptor: &IndexDescriptor,
    expected_rejections: u64,
    successful: cognivium_index_runtime::ExternalBuildMetricsSnapshot,
) {
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            })
            .unwrap()
    );
    let snapshot = runtime.snapshot();
    assert_eq!(snapshot.memory.used, 0);
    assert_eq!(snapshot.external_build_rejections, expected_rejections);
    assert_eq!(snapshot.external_build.successful_builds, 1);
    assert_eq!(
        snapshot.external_build.source_records_total,
        successful.source_records_total
    );
    assert_eq!(
        snapshot.external_build.source_bytes_total,
        successful.source_bytes_total
    );
    assert_eq!(
        snapshot.external_build.output_records_total,
        successful.output_records_total
    );
    assert_eq!(
        snapshot.external_build.final_bytes_total,
        successful.final_bytes_total
    );
    assert_eq!(device.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert!(
        std::fs::read_dir(artifact_root.join("generations"))
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".tmp-"))
    );
}

fn query_digest(
    runtime: &IndexMemoryRuntime,
    provider: &PagedFullTextIndexProvider,
    store: &LocalArtifactStore,
    descriptor: &IndexDescriptor,
    normalized: &[u8],
    manifest: &Digest,
) -> Digest {
    let artifact = store
        .open_range(
            &ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            },
            manifest,
        )
        .unwrap();
    let index = runtime
        .open_range(provider, descriptor.clone(), normalized, artifact)
        .unwrap();
    let digest = search_digest(index.as_ref(), descriptor.generation);
    drop(index);
    assert_eq!(runtime.snapshot().memory.used, 0);
    digest
}

fn search_digest(index: &dyn MutableIndex, generation: Generation) -> Digest {
    let mut budget = ResourceBudget::new(
        100_000,
        QUERY_BYTES as u64,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-fault").unwrap(),
                terms: vec!["hot".to_owned()],
                mode: FullTextMode::Any,
                limit: 25,
                snapshot: CommitSeq(DOCUMENTS as u64),
            },
            &mut budget,
        )
        .unwrap();
    assert_eq!(result.ids.len(), 25, "generation {generation:?}");
    Digest::blake3(&serde_json::to_vec(&result).unwrap())
}

fn source(
    provider: &PagedFullTextIndexProvider,
    descriptor: &IndexDescriptor,
    normalized: &[u8],
) -> GeneratedSource {
    GeneratedSource::new(
        (0..DOCUMENTS).map(hot_delta).collect(),
        provider,
        descriptor,
        normalized,
    )
}

fn hot_delta(ordinal: usize) -> IndexDelta {
    let mut text = String::with_capacity(2_048);
    for position in 0..128 {
        text.push_str("hot ");
        text.push_str(&format!("gap{position:03} "));
    }
    IndexDelta {
        commit_seq: CommitSeq((ordinal + 1) as u64),
        tenant: TenantId::parse("tenant-fault").unwrap(),
        resource_id: ResourceId::parse(format!("document-{ordinal:08}")).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: Some(text),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn provider() -> (PagedFullTextIndexProvider, Vec<u8>) {
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                AnalyzerLimits {
                    max_input_bytes: 4 * 1024 * 1024,
                    max_tokens: 1_000_000,
                    max_term_bytes: 4_096,
                },
            )
            .unwrap(),
        ))
        .unwrap();
    let provider = PagedFullTextIndexProvider::new(
        ProviderId::parse("builtin.bm25.paged").unwrap(),
        analyzers,
        PagedFullTextResources::isolated(QUERY_BYTES),
    );
    let config = PagedFullTextConfig {
        bm25: Bm25Config {
            max_documents: DOCUMENTS as u64,
            max_positions_per_document: 1_000_000,
            max_overlay_documents: 10_000,
            max_query_terms: 128,
            ..Bm25Config::default()
        },
        compression: PagedFullTextCompression::Raw,
        max_terms: 1_000_000,
        max_tenants: 1,
        max_pages: 2_000_000,
        max_query_io_bytes: QUERY_BYTES as u64,
        max_query_candidates: (DOCUMENTS * 512) as u64,
        ..PagedFullTextConfig::default()
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    (provider, normalized)
}

fn descriptor(
    provider: &PagedFullTextIndexProvider,
    normalized: &[u8],
    generation: u64,
) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("paged-fulltext-fault-matrix").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(generation),
        config_digest: Digest::blake3(normalized),
    }
}

fn seed(descriptor: &IndexDescriptor, shape: ExternalBuildSourceShape) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    }
}
