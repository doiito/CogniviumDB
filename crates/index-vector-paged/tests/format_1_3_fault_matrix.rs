use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, ExternalBuildSourceShape,
    ExternalPublishedArtifacts, FormatVersion, IndexDelta, IndexDeltaSource, IndexDescriptor,
    IndexProvider, IndexQuery, IndexWatermark, VectorMetric, VectorNormalization,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_testkit::{
    FaultController, FaultEffect, FaultPhase, FaultSpec, FaultingExternalBuilder, FaultingSource,
};
use cognivium_index_vector_paged::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorIndexProvider, PagedVectorPartitioning, PagedVectorResources,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;

const FORMAT: FormatVersion = FormatVersion { major: 1, minor: 3 };
const SNAPSHOT: CommitSeq = CommitSeq(9);
const DIMENSION: usize = 64;
const LARGE_IGNORED_TEXT_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug)]
struct VectorSource {
    shape: ExternalBuildSourceShape,
    values: std::vec::IntoIter<IndexDelta>,
}

impl VectorSource {
    fn new(values: Vec<IndexDelta>) -> Self {
        let sizes = values
            .iter()
            .map(|value| index_delta_memory_bytes(value).unwrap())
            .collect::<Vec<_>>();
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: SNAPSHOT,
                maximum_records: values.len() as u64,
                maximum_input_bytes: sizes.iter().sum(),
                maximum_record_bytes: sizes.into_iter().max().unwrap_or(0),
                maximum_text_bytes: LARGE_IGNORED_TEXT_BYTES as u64,
            }
            .validate()
            .unwrap(),
            values: values.into_iter(),
        }
    }
}

impl IndexDeltaSource for VectorSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

struct Fixture {
    provider: PagedVectorIndexProvider,
    normalized: Vec<u8>,
}

impl Fixture {
    fn new() -> Self {
        let resources = PagedVectorResources::isolated(128 * 1024 * 1024);
        resources
            .segmented_quantizers
            .register(Arc::new(SegmentedRaBitQ4::new()))
            .unwrap();
        resources
            .partitioners
            .register(Arc::new(PortableCentroidPartitioner::new()))
            .unwrap();
        let provider = PagedVectorIndexProvider::new(
            ProviderId::parse("builtin.vector.paged-exact").unwrap(),
            resources,
        );
        let normalized = provider
            .normalize_config(&serde_json::to_vec(&config()).unwrap())
            .unwrap();
        Self {
            provider,
            normalized,
        }
    }

    fn descriptor(&self, generation: u64) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("claim-vector-format-1-3-faults").unwrap(),
            provider: self.provider.provider_id(),
            domain: Domain::Claim,
            capabilities: self.provider.capabilities_for_format(FORMAT).unwrap(),
            format: FORMAT,
            generation: Generation(generation),
            config_digest: self.provider.validate(&self.normalized).unwrap(),
        }
    }

    fn key(&self, generation: u64) -> ArtifactKey {
        ArtifactKey {
            index_id: self.descriptor(generation).id,
            generation: Generation(generation),
        }
    }

    fn seed(&self, descriptor: &IndexDescriptor) -> ArtifactManifestSeed {
        ArtifactManifestSeed {
            format: FORMAT,
            key: ArtifactKey {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
            },
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: SNAPSHOT,
                delta_seq: SNAPSHOT,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        }
    }

    fn attempt(
        &self,
        store: &LocalArtifactStore,
        generation: u64,
        fault: Option<FaultSpec>,
    ) -> (
        Result<ExternalPublishedArtifacts>,
        Option<Arc<FaultController>>,
    ) {
        let controller = fault.map(|value| FaultController::new(value).unwrap());
        let result = self.attempt_controlled(store, generation, controller.clone());
        (result, controller)
    }

    fn attempt_controlled(
        &self,
        store: &LocalArtifactStore,
        generation: u64,
        controller: Option<Arc<FaultController>>,
    ) -> Result<ExternalPublishedArtifacts> {
        let descriptor = self.descriptor(generation);
        let mut source: Box<dyn IndexDeltaSource> = Box::new(VectorSource::new(records()));
        let plan = self
            .provider
            .external_build_plan(&descriptor, &self.normalized, source.shape())
            .unwrap();
        let mut builder = self
            .provider
            .create_external(descriptor.clone(), &self.normalized, plan)
            .unwrap();
        if let Some(controller) = &controller {
            source = Box::new(FaultingSource::new(source, controller.clone()));
            builder = Box::new(FaultingExternalBuilder::new(builder, controller.clone()));
        }
        store.publish_external(self.seed(&descriptor), source.as_mut(), plan, builder)
    }

    fn publish(&self, store: &LocalArtifactStore, generation: u64) -> ExternalPublishedArtifacts {
        let published = self.attempt(store, generation, None).0.unwrap();
        assert_eq!(published.manifest.body.files.len(), 6);
        assert_eq!(published.output.receipt.final_file_count, 6);
        published
    }

    fn query_digest(
        &self,
        store: &LocalArtifactStore,
        generation: u64,
        manifest_digest: &Digest,
    ) -> Digest {
        let descriptor = self.descriptor(generation);
        let range = store
            .open_range(&self.key(generation), manifest_digest)
            .unwrap();
        let index = self
            .provider
            .open_range(descriptor, &self.normalized, range)
            .unwrap();
        index.verify().unwrap();
        let mut budget = ResourceBudget::new(
            100_000,
            128 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        );
        let result = index
            .search(
                &IndexQuery::VectorKnn {
                    tenant: TenantId::parse("tenant-alpha").unwrap(),
                    vector: vector(4),
                    limit: 9,
                    snapshot: SNAPSHOT,
                },
                &mut budget,
            )
            .unwrap();
        Digest::blake3(&serde_json::to_vec(&result).unwrap())
    }
}

#[derive(Debug, Clone, Copy)]
struct PhaseCounts {
    source_next: u64,
    scratch_write: u64,
    scratch_read: u64,
    scratch_open: u64,
    scratch_remove: u64,
    final_write: u64,
    final_open: u64,
    final_read: u64,
}

impl PhaseCounts {
    fn calibrate(fixture: &Fixture, store: &LocalArtifactStore, next: &mut u64) -> Self {
        let mut count = |phase| {
            let generation = *next;
            *next += 1;
            let fault = spec(phase, u64::MAX, FaultEffect::Error);
            let (result, controller) = fixture.attempt(store, generation, Some(fault));
            let published = result.unwrap();
            assert_eq!(published.manifest.body.files.len(), 6);
            let controller = controller.unwrap();
            assert_eq!(controller.hits(), 0);
            controller.calls()
        };
        let counts = Self {
            source_next: count(FaultPhase::SourceNext),
            scratch_write: count(FaultPhase::ScratchWrite),
            scratch_read: count(FaultPhase::ScratchRead),
            scratch_open: count(FaultPhase::ScratchOpen),
            scratch_remove: count(FaultPhase::ScratchRemove),
            final_write: count(FaultPhase::FinalWrite),
            final_open: count(FaultPhase::FinalOpen),
            final_read: count(FaultPhase::FinalRead),
        };
        assert!(counts.source_next > 0);
        assert!(counts.scratch_write > 0);
        assert!(counts.scratch_read > 0);
        assert!(counts.scratch_remove > 0);
        assert_eq!(counts.final_write, 6);
        assert!(counts.final_open >= 6);
        assert!(counts.final_read > 0);
        counts
    }
}

fn config() -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: DIMENSION as u32,
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        data_page_bytes: 16 * 1024,
        directory_leaf_bytes: 16 * 1024,
        compression: PagedVectorCompression::AdaptiveLz4Fast,
        max_page_expansion_ratio: 128,
        max_documents: 1_000,
        max_tenants: 16,
        max_pages: 1_000,
        max_overlay_documents: 1_000,
        max_query_k: 100,
        max_rerank_candidates: 1_000,
        candidate_quantization: Some(PagedVectorCandidateQuantization {
            build_seed: 17,
            exact_scan_threshold: 1,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorCandidateQuantization::default()
        }),
        partitioning: Some(PagedVectorPartitioning {
            build_seed: 19,
            partition_count: 4,
            max_training_vectors: 64,
            training_iterations: 3,
            nprobe: 4,
            max_partitions_per_tenant: 4,
            maximum_partition_skew_permille: 1_000_000,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorPartitioning::default()
        }),
    }
}

fn vector(seed: usize) -> Vec<f32> {
    (0..DIMENSION)
        .map(|dimension| ((seed * 31 + dimension * 17) % 101 + 1) as f32 / 101.0)
        .collect()
}

fn records() -> Vec<IndexDelta> {
    (0..SNAPSHOT.0 as usize)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse("tenant-alpha").unwrap(),
            resource_id: ResourceId::parse(format!("record-{ordinal:04}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: Some("x".repeat(LARGE_IGNORED_TEXT_BYTES)),
            vector: Some(vector(ordinal)),
            prior_vector_presence: Some(false),
            links: Vec::new(),
            graph: None,
        })
        .collect()
}

fn spec(phase: FaultPhase, occurrence: u64, effect: FaultEffect) -> FaultSpec {
    FaultSpec {
        phase,
        occurrence,
        effect,
    }
}

fn boundaries(count: u64) -> Vec<u64> {
    BTreeSet::from([1, count.div_ceil(2), count])
        .into_iter()
        .filter(|value| *value > 0)
        .collect()
}

fn every(output: &mut Vec<FaultSpec>, phase: FaultPhase, count: u64, effect: FaultEffect) {
    output.extend((1..=count).map(|occurrence| spec(phase, occurrence, effect)));
}

fn boundary_cases(output: &mut Vec<FaultSpec>, phase: FaultPhase, count: u64, effect: FaultEffect) {
    output.extend(
        boundaries(count)
            .into_iter()
            .map(|occurrence| spec(phase, occurrence, effect)),
    );
}

fn error_cases(counts: PhaseCounts) -> Vec<FaultSpec> {
    let mut cases = Vec::new();
    boundary_cases(
        &mut cases,
        FaultPhase::SourceNext,
        counts.source_next,
        FaultEffect::Error,
    );
    every(
        &mut cases,
        FaultPhase::ScratchWrite,
        counts.scratch_write,
        FaultEffect::Error,
    );
    boundary_cases(
        &mut cases,
        FaultPhase::ScratchWrite,
        counts.scratch_write,
        FaultEffect::PartialWrite,
    );
    for effect in [FaultEffect::ReadError, FaultEffect::CorruptRead] {
        boundary_cases(
            &mut cases,
            FaultPhase::ScratchRead,
            counts.scratch_read,
            effect,
        );
    }
    every(
        &mut cases,
        FaultPhase::ScratchOpen,
        counts.scratch_open,
        FaultEffect::Error,
    );
    every(
        &mut cases,
        FaultPhase::ScratchRemove,
        counts.scratch_remove,
        FaultEffect::Error,
    );
    for effect in [FaultEffect::Error, FaultEffect::PartialWrite] {
        every(
            &mut cases,
            FaultPhase::FinalWrite,
            counts.final_write,
            effect,
        );
    }
    every(
        &mut cases,
        FaultPhase::FinalOpen,
        counts.final_open,
        FaultEffect::Error,
    );
    boundary_cases(
        &mut cases,
        FaultPhase::FinalRead,
        counts.final_read,
        FaultEffect::ReadError,
    );
    for occurrence in [1, counts.final_read] {
        cases.push(spec(
            FaultPhase::FinalRead,
            occurrence,
            FaultEffect::CorruptRead,
        ));
    }
    cases
}

fn process_exit_cases(counts: PhaseCounts) -> Vec<FaultSpec> {
    let mut cases = Vec::new();
    boundary_cases(
        &mut cases,
        FaultPhase::SourceNext,
        counts.source_next,
        FaultEffect::ProcessExit,
    );
    for (phase, count) in [
        (FaultPhase::ScratchWrite, counts.scratch_write),
        (FaultPhase::ScratchOpen, counts.scratch_open),
        (FaultPhase::ScratchRemove, counts.scratch_remove),
        (FaultPhase::FinalWrite, counts.final_write),
        (FaultPhase::FinalOpen, counts.final_open),
    ] {
        every(&mut cases, phase, count, FaultEffect::ProcessExit);
    }
    boundary_cases(
        &mut cases,
        FaultPhase::ScratchRead,
        counts.scratch_read,
        FaultEffect::ProcessExit,
    );
    boundary_cases(
        &mut cases,
        FaultPhase::FinalRead,
        counts.final_read,
        FaultEffect::ProcessExit,
    );
    cases
}

fn panic_cases(counts: PhaseCounts) -> Vec<FaultSpec> {
    [
        (FaultPhase::SourceNext, counts.source_next),
        (FaultPhase::ScratchWrite, counts.scratch_write),
        (FaultPhase::ScratchRead, counts.scratch_read),
        (FaultPhase::ScratchOpen, counts.scratch_open),
        (FaultPhase::ScratchRemove, counts.scratch_remove),
        (FaultPhase::FinalWrite, counts.final_write),
        (FaultPhase::FinalOpen, counts.final_open),
        (FaultPhase::FinalRead, counts.final_read),
    ]
    .into_iter()
    .filter(|(_, count)| *count > 0)
    .map(|(phase, _)| spec(phase, 1, FaultEffect::Panic))
    .collect()
}

fn assert_staging_empty(root: &std::path::Path) {
    assert!(
        fs::read_dir(root.join("staging"))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == ".layout-v1")
    );
}

fn assert_retry(
    fixture: &Fixture,
    store: &LocalArtifactStore,
    generation: u64,
) -> ExternalPublishedArtifacts {
    let retry = fixture.publish(store, generation);
    fixture.query_digest(store, generation, &retry.manifest.manifest_digest);
    retry
}

#[test]
fn format_1_3_error_matrix_preserves_old_generation_and_same_generation_retry() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone()).unwrap();
    let fixture = Fixture::new();
    let old = fixture.publish(&store, 1);
    assert!(old.output.receipt.spill_runs >= 2);
    assert!(old.output.receipt.merge_passes >= 1);
    let old_digest = fixture.query_digest(&store, 1, &old.manifest.manifest_digest);
    let mut next = 10;
    let counts = PhaseCounts::calibrate(&fixture, &store, &mut next);

    for fault in error_cases(counts) {
        let generation = next;
        next += 1;
        let (result, controller) = fixture.attempt(&store, generation, Some(fault));
        assert!(result.is_err(), "fault did not fail: {fault:?}");
        assert_eq!(
            controller.unwrap().hits(),
            1,
            "fault was not hit: {fault:?}"
        );
        assert!(
            !store.contains(&fixture.key(generation)).unwrap(),
            "{fault:?}"
        );
        assert_staging_empty(root.path());
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        assert_eq!(
            fixture.query_digest(&store, 1, &old.manifest.manifest_digest),
            old_digest,
            "fault changed the old generation: {fault:?}"
        );
        assert_retry(&fixture, &store, generation);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }
}

#[test]
fn format_1_3_panic_matrix_releases_owned_state_and_retries() {
    let calibration_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let calibration_store = LocalArtifactStore::open(calibration_root.path()).unwrap();
    let calibration_fixture = Fixture::new();
    let mut next = 900;
    let counts = PhaseCounts::calibrate(&calibration_fixture, &calibration_store, &mut next);
    drop(calibration_store);

    for (offset, fault) in panic_cases(counts).into_iter().enumerate() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone()).unwrap();
        let fixture = Fixture::new();
        let old = fixture.publish(&store, 1);
        let old_digest = fixture.query_digest(&store, 1, &old.manifest.manifest_digest);
        let generation = 1_000 + offset as u64;
        let controller = FaultController::new(fault).unwrap();
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = fixture.attempt_controlled(&store, generation, Some(controller.clone()));
        }));
        assert!(unwind.is_err(), "fault did not panic: {fault:?}");
        assert_eq!(controller.hits(), 1, "fault was not hit: {fault:?}");
        assert!(!store.contains(&fixture.key(generation)).unwrap());
        assert_staging_empty(root.path());
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        assert_eq!(
            fixture.query_digest(&store, 1, &old.manifest.manifest_digest),
            old_digest
        );
        assert_retry(&fixture, &store, generation);
    }
}

#[test]
fn format_1_3_process_exit_matrix_reconciles_and_retries() {
    let calibration_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let calibration_store = LocalArtifactStore::open(calibration_root.path()).unwrap();
    let calibration_fixture = Fixture::new();
    let mut next = 2_000;
    let counts = PhaseCounts::calibrate(&calibration_fixture, &calibration_store, &mut next);
    drop(calibration_store);

    for (offset, fault) in process_exit_cases(counts).into_iter().enumerate() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let fixture = Fixture::new();
        let old_store = LocalArtifactStore::open(root.path()).unwrap();
        let old = fixture.publish(&old_store, 1);
        let old_digest = fixture.query_digest(&old_store, 1, &old.manifest.manifest_digest);
        drop(old_store);
        let generation = 3_000 + offset as u64;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("format_1_3_fault_process_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_VECTOR_1_3_FAULT_ROOT", root.path())
            .env(
                "COGNIVIUM_VECTOR_1_3_FAULT_GENERATION",
                generation.to_string(),
            )
            .env(
                "COGNIVIUM_VECTOR_1_3_FAULT_SPEC",
                serde_json::to_string(&fault).unwrap(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "fault did not exit: {fault:?}");

        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone()).unwrap();
        assert_staging_empty(root.path());
        assert!(
            !store.contains(&fixture.key(generation)).unwrap(),
            "{fault:?}"
        );
        assert_eq!(
            fixture.query_digest(&store, 1, &old.manifest.manifest_digest),
            old_digest,
            "fault changed the old generation: {fault:?}"
        );
        assert_retry(&fixture, &store, generation);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }
}

#[test]
fn format_1_3_fault_process_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_VECTOR_1_3_FAULT_ROOT") else {
        return;
    };
    let generation = std::env::var("COGNIVIUM_VECTOR_1_3_FAULT_GENERATION")
        .unwrap()
        .parse()
        .unwrap();
    let fault =
        serde_json::from_str(&std::env::var("COGNIVIUM_VECTOR_1_3_FAULT_SPEC").unwrap()).unwrap();
    let store = LocalArtifactStore::open(root).unwrap();
    let fixture = Fixture::new();
    let _ = fixture.attempt(&store, generation, Some(fault));
    panic!("process-exit fault was not reached: {fault:?}");
}
