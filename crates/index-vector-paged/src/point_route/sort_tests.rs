use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::{DuplicatePolicy, SortPlan, SortPolicy, SourceShape};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactReadWriteSeek, ArtifactSeekableFileEmitter,
    ArtifactStore, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, FormatVersion, IndexWatermark, ScratchArtifact, ScratchId,
    VerifiedArtifactCopyEmitter,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct VecPointSource(std::vec::IntoIter<PointRouteRecord>);

impl PointRouteRecordSource for VecPointSource {
    fn next_record(&mut self) -> Result<Option<PointRouteRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct BytesSource(Vec<u8>);

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "offset"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "range"))?;
        output.copy_from_slice(
            self.0
                .get(start..end)
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "range"))?,
        );
        Ok(())
    }
}

#[derive(Debug, Default)]
struct MemoryWorkspace {
    next: u64,
    scratch: BTreeMap<ScratchId, Vec<u8>>,
}

impl MemoryWorkspace {
    fn insert(&mut self, bytes: Vec<u8>) -> ScratchArtifact {
        self.next += 1;
        let id = ScratchId::from_workspace(self.next);
        let artifact = ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
            source: Arc::new(BytesSource(bytes.clone())),
        };
        self.scratch.insert(id, bytes);
        artifact
    }
}

impl ArtifactBuildWorkspace for MemoryWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        Ok(self.insert(bytes))
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        let mut output = Cursor::new(Vec::new());
        emitter.emit(&mut output as &mut dyn ArtifactReadWriteSeek)?;
        Ok(self.insert(output.into_inner()))
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let bytes = self
            .scratch
            .get(&id)
            .ok_or_else(|| StableError::new("TEST_WORKSPACE", "missing scratch"))?;
        Ok(ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes),
            source: Arc::new(BytesSource(bytes.clone())),
        })
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch
            .remove(&id)
            .ok_or_else(|| StableError::new("TEST_WORKSPACE", "missing scratch"))?;
        Ok(())
    }

    fn write_final(&mut self, _: &str, _: &mut dyn ArtifactFileEmitter) -> Result<ArtifactFile> {
        Err(StableError::new("TEST_WORKSPACE", "final unsupported"))
    }

    fn open_final(&self, _: &str) -> Result<ArtifactRangeFile> {
        Err(StableError::new("TEST_WORKSPACE", "final unsupported"))
    }
}

#[derive(Debug, Clone, Copy)]
struct SortPublishReceipt {
    pipeline: PointRoutePipelineReceipt,
}

#[derive(Debug)]
struct SortWorkspaceProducer {
    source: Vec<PointRouteRecord>,
    pipeline_plan: PointRoutePipelinePlan,
    workspace_plan: ArtifactWorkspacePlan,
    identity: PointRouteFileIdentity,
}

impl ArtifactWorkspaceProducer for SortWorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.workspace_plan
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut source = VecPointSource(self.source.into_iter());
        let mut scratch_budget = scrub_budget(
            self.pipeline_plan.tree.final_bytes_upper_bound,
            self.pipeline_plan.shape.record_count,
        );
        let built = build_point_route_scratch(
            &mut source,
            workspace,
            self.pipeline_plan,
            self.identity,
            &mut scratch_budget,
        )?;
        let receipt = built.receipt;
        let tree_scratch = built.artifact();
        let tree_id = built.scratch_id();
        let tree_expected = ArtifactFile {
            bytes: tree_scratch.bytes,
            digest: tree_scratch.digest.clone(),
        };

        let mut copy =
            VerifiedArtifactCopyEmitter::new(tree_scratch.source.clone(), tree_expected.clone())?;
        let final_file = workspace.write_final("point-route.bin", &mut copy)?;
        drop(copy);
        if final_file != tree_expected {
            return Err(StableError::new(
                "TEST_POINT_SORT",
                "tree changed during final copy",
            ));
        }
        let reopened = workspace.open_final("point-route.bin")?;
        let final_index = PointRouteIndex::open(
            reopened.source,
            16 * 1024,
            self.identity,
            PointRouteMetrics::default(),
        )?;
        let mut final_budget = scrub_budget(receipt.tree.file_bytes, receipt.tree.entry_count);
        let final_report = final_index.scrub_structural(&mut final_budget, |_, _| Ok(()))?;
        if final_report != receipt.structural_scrub {
            return Err(StableError::new(
                "TEST_POINT_SORT",
                "scratch and final tree scrubs disagree",
            ));
        }

        drop(built);
        workspace.remove_scratch(tree_id)?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 1,
                checked_entries: final_report.entry_count,
                checked_pages: final_report.node_count,
                checked_bytes: final_report.checked_bytes,
                full_artifact: false,
                verification_digest: final_file.digest,
            },
            SortPublishReceipt { pipeline: receipt },
        ))
    }
}

fn identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 1_000_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

fn record(index: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse(format!("tenant-{:03}", index % 17)).unwrap(),
            ResourceId::parse(format!("resource-{index:08}")).unwrap(),
        ),
        locator: PointLocator {
            partition_ordinal: index % 31,
            fp32_page_offset: 4_096 + u64::from(index / 8) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: index % 8,
            page_header_crc32: index.wrapping_mul(97),
        },
    }
}

fn sort_plan(records: &[PointRouteRecord]) -> SortPlan {
    sort_plan_with(records, 73, DuplicatePolicy::Reject)
}

fn sort_plan_with(
    records: &[PointRouteRecord],
    maximum_records_per_run: u32,
    duplicate_policy: DuplicatePolicy,
) -> SortPlan {
    let wire = records
        .iter()
        .map(|record| encode_point_route_sort_record(record, identity()).unwrap())
        .collect::<Vec<_>>();
    SortPlan::build(
        SourceShape {
            records: records.len() as u64,
            key_bytes: wire.iter().map(|(key, _)| key.len() as u64).sum(),
            value_bytes: wire.iter().map(|(_, value)| value.len() as u64).sum(),
            maximum_key_bytes: wire
                .iter()
                .map(|(key, _)| key.len() as u32)
                .max()
                .unwrap_or(0),
            maximum_value_bytes: wire
                .iter()
                .map(|(_, value)| value.len() as u32)
                .max()
                .unwrap_or(0),
        },
        sort_policy(maximum_records_per_run, duplicate_policy),
    )
    .unwrap()
}

fn sort_policy(maximum_records_per_run: u32, duplicate_policy: DuplicatePolicy) -> SortPolicy {
    SortPolicy {
        run_memory_bytes: 64 * 1024,
        maximum_records_per_run,
        fan_in: 3,
        duplicate_policy,
        ..SortPolicy::default()
    }
}

#[test]
fn sort_rejects_cross_run_duplicates_shape_drift_and_wrong_policy() {
    let duplicated = vec![record(0), record(1), record(0)];
    let duplicate_plan = sort_plan_with(&duplicated, 1, DuplicatePolicy::Reject);
    let mut duplicate_source = VecPointSource(duplicated.into_iter());
    let mut duplicate_workspace = MemoryWorkspace::default();
    assert_eq!(
        sort_point_route_records(
            &mut duplicate_source,
            &mut duplicate_workspace,
            duplicate_plan,
            identity(),
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );

    let declared = vec![record(0), record(1)];
    let mut short_source = VecPointSource(vec![record(0)].into_iter());
    let mut short_workspace = MemoryWorkspace::default();
    assert_eq!(
        sort_point_route_records(
            &mut short_source,
            &mut short_workspace,
            sort_plan(&declared),
            identity(),
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_POINT_ROUTE_SORT_CONTRACT"
    );

    let wrong_policy = sort_plan_with(&declared, 73, DuplicatePolicy::Identical);
    let mut valid_source = VecPointSource(declared.into_iter());
    let mut untouched = MemoryWorkspace::default();
    assert_eq!(
        sort_point_route_records(&mut valid_source, &mut untouched, wrong_policy, identity(),)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert!(untouched.scratch.is_empty());
}

#[test]
fn empty_sort_has_no_run_no_scratch_and_one_canonical_receipt() {
    let plan = sort_plan(&[]);
    let mut source = VecPointSource(Vec::new().into_iter());
    let mut workspace = MemoryWorkspace::default();
    let output = sort_point_route_records(&mut source, &mut workspace, plan, identity()).unwrap();
    assert!(output.run.is_none());
    assert_eq!(output.receipt, PointRouteSortReceipt::default());
    assert!(workspace.scratch.is_empty());
}

#[test]
fn pipeline_shape_derives_exact_sort_tree_and_lifetime_plans() {
    assert!(
        PointRoutePipelineShape {
            tenant_bytes: 1,
            ..PointRoutePipelineShape::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        PointRoutePipelineShape {
            record_count: u64::MAX,
            tenant_bytes: u64::MAX,
            resource_id_bytes: u64::MAX,
            maximum_tenant_bytes: 1,
            maximum_resource_id_bytes: 1,
            maximum_tuple_bytes: 2,
        }
        .validate()
        .is_err()
    );
    let mut records = (0..257).map(record).collect::<Vec<_>>();
    records.push(PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse(format!("tenant-{}", "t".repeat(200))).unwrap(),
            ResourceId::parse("resource-short").unwrap(),
        ),
        locator: record(300).locator,
    });
    records.push(PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse("tenant-short").unwrap(),
            ResourceId::parse(format!("resource-{}", "r".repeat(200))).unwrap(),
        ),
        locator: record(301).locator,
    });
    let shape = PointRoutePipelineShape::from_records(&records).unwrap();
    let plan =
        plan_point_route_pipeline(shape, sort_policy(73, DuplicatePolicy::Reject), 16 * 1024)
            .unwrap();
    assert_eq!(plan.sort.shape, sort_plan(&records).shape);
    assert_eq!(plan.tree.shape, shape.tree_shape());
    assert!(
        plan.maximum_scratch_bytes
            >= plan
                .sort
                .maximum_final_bytes
                .checked_add(plan.tree.final_bytes_upper_bound)
                .unwrap()
    );
    assert!(plan.maximum_scratch_entries >= 2);
    assert_eq!(plan.validate().unwrap(), plan);
    assert_eq!(plan.workspace_plan().unwrap().final_file_count, 1);

    let mut forged = plan;
    forged.maximum_scratch_bytes += 1;
    let mut source = VecPointSource(vec![record(0)].into_iter());
    let mut workspace = MemoryWorkspace::default();
    let mut budget = scrub_budget(plan.tree.final_bytes_upper_bound, 1);
    assert_eq!(
        build_point_route_scratch(&mut source, &mut workspace, forged, identity(), &mut budget,)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_PIPELINE_CONTRACT"
    );
    assert_eq!(source.0.len(), 1);
    assert!(workspace.scratch.is_empty());
}

#[test]
fn empty_pipeline_builds_one_scrubbed_tree_scratch_without_a_sort_run() {
    let plan = plan_point_route_pipeline(
        PointRoutePipelineShape::default(),
        sort_policy(73, DuplicatePolicy::Reject),
        16 * 1024,
    )
    .unwrap();
    let mut source = VecPointSource(Vec::new().into_iter());
    let mut workspace = MemoryWorkspace::default();
    let mut budget = scrub_budget(plan.tree.final_bytes_upper_bound, 0);
    let built =
        build_point_route_scratch(&mut source, &mut workspace, plan, identity(), &mut budget)
            .unwrap();
    assert_eq!(built.artifact().bytes, POINT_ROUTE_FILE_HEADER_BYTES as u64);
    assert_eq!(built.receipt.sort, PointRouteSortReceipt::default());
    assert_eq!(built.receipt.tree.entry_count, 0);
    assert_eq!(built.receipt.structural_scrub.checked_bytes, 256);
    assert_eq!(built.receipt.scratch_peak_entries, 1);
    let id = built.scratch_id();
    drop(built);
    workspace.remove_scratch(id).unwrap();
    assert!(workspace.scratch.is_empty());
}

fn scrub_budget(bytes: u64, records: u64) -> ResourceBudget {
    ResourceBudget::new(
        usize::try_from(records).unwrap(),
        bytes.saturating_mul(2),
        Deadline::after(Duration::from_secs(10)),
    )
}

#[test]
fn multi_run_multi_pass_sort_builds_and_publishes_canonical_point_route() {
    let mut ordered = (0..10_000).map(record).collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.key.cmp(&right.key));
    let source = (0..10_000)
        .map(|position| record((position * 9_973) % 10_000))
        .collect::<Vec<_>>();
    let pipeline_plan = plan_point_route_pipeline(
        PointRoutePipelineShape::from_records(&ordered).unwrap(),
        sort_policy(73, DuplicatePolicy::Reject),
        16 * 1024,
    )
    .unwrap();
    assert!(pipeline_plan.sort.initial_runs > 1);
    assert!(pipeline_plan.sort.merge_passes > 1);

    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let key = cognivium_index_api::ArtifactKey {
        index_id: IndexId::parse("point-route-sort-workspace").unwrap(),
        generation: Generation(1),
    };
    let published = store
        .publish_workspace(
            ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 3 },
                key: key.clone(),
                provider: ProviderId::parse("builtin.vector.point-route-sort-test").unwrap(),
                descriptor_digest: Digest::blake3(b"point-route-sort-descriptor"),
                config_digest: Digest::blake3(b"point-route-sort-config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(10_000),
                    delta_seq: CommitSeq(10_000),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            Box::new(SortWorkspaceProducer {
                source,
                pipeline_plan,
                workspace_plan: pipeline_plan.workspace_plan().unwrap(),
                identity: identity(),
            }),
        )
        .unwrap();
    let verification = published.output.verification.clone();
    let receipt = published
        .output
        .into_receipt::<SortPublishReceipt>()
        .unwrap();
    assert_eq!(receipt.pipeline.sort.initial_runs, 137);
    assert_eq!(receipt.pipeline.sort.merge_passes, 5);
    assert_eq!(receipt.pipeline.sort.scratch_peak_entries, 138);
    assert_eq!(receipt.pipeline.sort.source_records, 10_000);
    assert_eq!(receipt.pipeline.tree.entry_count, 10_000);
    assert_eq!(verification.checked_entries, 10_000);
    assert!(!verification.full_artifact);
    assert_eq!(
        published.workspace.scratch_peak_entries,
        receipt.pipeline.scratch_peak_entries
    );

    let snapshot = store
        .open_range(&key, &published.manifest.manifest_digest)
        .unwrap();
    let file = snapshot.files.get("point-route.bin").unwrap();
    let index = PointRouteIndex::open(
        file.source.clone(),
        16 * 1024,
        identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    let keys = [
        ordered[0].key.clone(),
        ordered[5_000].key.clone(),
        ordered[9_999].key.clone(),
    ];
    let mut budget = ResourceBudget::new(
        keys.len(),
        file.metadata.bytes,
        Deadline::after(Duration::from_secs(10)),
    );
    let located = index.locate(&keys, &mut budget).unwrap();
    assert_eq!(located[0], Some(ordered[0].locator));
    assert_eq!(located[1], Some(ordered[5_000].locator));
    assert_eq!(located[2], Some(ordered[9_999].locator));
}
