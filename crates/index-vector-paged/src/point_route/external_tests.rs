use std::io;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::{
    DuplicatePolicy, RunWriter, SortPlan, SortPolicy, SortRecord, SourceShape,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactSeekableFileEmitter,
    ArtifactStore, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, FormatVersion, IndexWatermark, VerifiedArtifactCopyEmitter,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;

mod reuse;

#[derive(Debug)]
struct WireCursor {
    records: Vec<(Vec<u8>, Vec<u8>)>,
    position: Option<usize>,
    fail_at: Option<usize>,
}

#[derive(Debug)]
struct WireBytesSource(Vec<u8>);

impl ArtifactByteSource for WireBytesSource {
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

#[derive(Debug)]
struct PointRouteWorkspaceProducer {
    records: Vec<PointRouteRecord>,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    plan: PointRouteBuildPlan,
}

impl ArtifactWorkspaceProducer for PointRouteWorkspaceProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        ArtifactWorkspacePlan {
            maximum_scratch_bytes: self.plan.final_bytes_upper_bound,
            maximum_workspace_bytes: self.plan.final_bytes_upper_bound * 2,
            maximum_scratch_entries: 1,
            maximum_final_bytes: self.plan.final_bytes_upper_bound,
            final_file_count: 1,
        }
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut point_emitter = PointRouteSeekableEmitter::new(
            cursor_for(&self.records),
            self.maximum_node_bytes,
            self.identity,
            self.plan,
        )?;
        let scratch = workspace.write_seekable_scratch(&mut point_emitter)?;
        let summary = point_emitter
            .summary()
            .ok_or_else(|| StableError::new("TEST_POINT_ROUTE", "missing scratch summary"))?;
        if scratch.bytes != summary.file_bytes {
            return Err(StableError::new(
                "TEST_POINT_ROUTE",
                "scratch bytes disagree with point-route summary",
            ));
        }
        let scratch_index = PointRouteIndex::open(
            scratch.source.clone(),
            self.maximum_node_bytes,
            self.identity,
            PointRouteMetrics::default(),
        )?;
        let mut scratch_budget = scrub_budget(summary.file_bytes, self.records.len());
        let scratch_report = scratch_index.scrub_structural(&mut scratch_budget, |_, _| Ok(()))?;

        let expected = ArtifactFile {
            bytes: scratch.bytes,
            digest: scratch.digest.clone(),
        };
        let mut copy = VerifiedArtifactCopyEmitter::new(scratch.source.clone(), expected.clone())?;
        let final_file = workspace.write_final("point-route.bin", &mut copy)?;
        if final_file != expected {
            return Err(StableError::new(
                "TEST_POINT_ROUTE",
                "final point-route bytes changed during verified copy",
            ));
        }
        let reopened = workspace.open_final("point-route.bin")?;
        let final_index = PointRouteIndex::open(
            reopened.source,
            self.maximum_node_bytes,
            self.identity,
            PointRouteMetrics::default(),
        )?;
        let mut final_budget = scrub_budget(summary.file_bytes, self.records.len());
        let final_report = final_index.scrub_structural(&mut final_budget, |_, _| Ok(()))?;
        if final_report != scratch_report {
            return Err(StableError::new(
                "TEST_POINT_ROUTE",
                "final point-route scrub differs from scratch scrub",
            ));
        }
        workspace.remove_scratch(scratch.id)?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 1,
                checked_entries: final_report.entry_count,
                checked_pages: final_report.node_count,
                checked_bytes: final_report.checked_bytes,
                full_artifact: false,
                verification_digest: final_file.digest,
            },
            final_report,
        ))
    }
}

fn scrub_budget(file_bytes: u64, records: usize) -> ResourceBudget {
    ResourceBudget::new(
        records,
        file_bytes.saturating_mul(2),
        Deadline::after(Duration::from_secs(10)),
    )
}

impl PointRouteSortedCursor for WireCursor {
    fn advance(&mut self) -> Result<bool> {
        let next = self.position.map_or(0, |position| position + 1);
        if self.fail_at == Some(next) {
            return Err(StableError::new("TEST_CURSOR_FAILURE", "injected"));
        }
        if next == self.records.len() {
            self.position = None;
            return Ok(false);
        }
        self.position = Some(next);
        Ok(true)
    }

    fn current(&self) -> Result<(&[u8], &[u8])> {
        let (key, value) = &self.records[self
            .position
            .ok_or_else(|| StableError::new("TEST_CURSOR_STATE", "no current record"))?];
        Ok((key, value))
    }
}

fn wire_identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 100_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

fn wire_record(tenant: &str, id: &str, ordinal: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse(tenant).unwrap(),
            ResourceId::parse(id).unwrap(),
        ),
        locator: PointLocator {
            partition_ordinal: ordinal % 5,
            fp32_page_offset: 4_096 + u64::from(ordinal / 4) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: ordinal % 4,
            page_header_crc32: ordinal.wrapping_mul(19),
        },
    }
}

fn cursor_for(records: &[PointRouteRecord]) -> WireCursor {
    WireCursor {
        records: records
            .iter()
            .map(|record| {
                let (key, value) = encode_point_route_sort_record(record, wire_identity()).unwrap();
                (key, value.to_vec())
            })
            .collect(),
        position: None,
        fail_at: None,
    }
}

fn external_run_for(records: &[PointRouteRecord]) -> (Vec<u8>, SortPlan) {
    let wire = records
        .iter()
        .map(|record| {
            let (key, value) = encode_point_route_sort_record(record, wire_identity()).unwrap();
            SortRecord::new(key, value.to_vec()).unwrap()
        })
        .collect::<Vec<_>>();
    let shape = SourceShape {
        records: wire.len() as u64,
        key_bytes: wire.iter().map(|record| record.key().len() as u64).sum(),
        value_bytes: wire.iter().map(|record| record.value().len() as u64).sum(),
        maximum_key_bytes: wire
            .iter()
            .map(|record| record.key().len() as u32)
            .max()
            .unwrap(),
        maximum_value_bytes: wire
            .iter()
            .map(|record| record.value().len() as u32)
            .max()
            .unwrap(),
    };
    let plan = SortPlan::build(
        shape,
        SortPolicy {
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
    )
    .unwrap();
    let body_bytes = wire
        .iter()
        .map(|record| record.encoded_bytes().unwrap())
        .sum();
    let mut writer = RunWriter::new(
        Vec::new(),
        plan,
        wire.len() as u64,
        body_bytes,
        wire.first().unwrap().key(),
        wire.last().unwrap().key(),
    )
    .unwrap();
    for record in &wire {
        writer.push(record).unwrap();
    }
    (writer.finish().unwrap(), plan)
}

#[test]
fn sort_key_wire_order_is_exactly_the_typed_tuple_order() {
    let mut records = [
        wire_record("租户", "资源", 0),
        wire_record("a", "z", 1),
        wire_record("aa", "0", 2),
        wire_record("a", "z0", 3),
        wire_record("b", "0", 4),
        wire_record("a", "zz", 5),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let encoded = records
        .iter()
        .map(|record| {
            encode_point_route_sort_record(record, wire_identity())
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    for (record, key) in records.iter().zip(encoded) {
        let (_, value) = encode_point_route_sort_record(record, wire_identity()).unwrap();
        assert_eq!(
            decode_point_route_sort_record(&key, &value, wire_identity()).unwrap(),
            *record
        );
    }
}

#[test]
fn fixed_value_envelope_detects_every_single_bit_change() {
    let record = wire_record("tenant", "resource", 7);
    let (key, value) = encode_point_route_sort_record(&record, wire_identity()).unwrap();
    for byte in 0..value.len() {
        for bit in 0..8 {
            let mut damaged = value;
            damaged[byte] ^= 1 << bit;
            assert!(
                decode_point_route_sort_record(&key, &damaged, wire_identity()).is_err(),
                "value byte {byte}, bit {bit} escaped integrity"
            );
        }
    }
    let mut trailing_key = key.clone();
    trailing_key.push(0);
    assert!(decode_point_route_sort_record(&trailing_key, &value, wire_identity()).is_err());
    let mut invalid_escape = key;
    invalid_escape[8] = 2;
    assert!(decode_point_route_sort_record(&invalid_escape, &value, wire_identity()).is_err());
}

#[test]
fn sorted_cursor_is_byte_identical_to_buffered_writer_without_collecting_in_adapter() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (expected, expected_summary) =
        build_point_route_file(records.clone(), 16 * 1024, wire_identity()).unwrap();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let actual = write_point_route_sorted_cursor(
        std::io::Cursor::new(Vec::new()),
        &mut cursor_for(&records),
        16 * 1024,
        wire_identity(),
        plan,
    )
    .unwrap();
    assert_eq!(actual.summary, expected_summary);
    assert_eq!(actual.output.into_inner(), expected);
}

#[test]
fn governed_external_run_cursor_is_byte_identical_to_buffered_point_route() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (expected, expected_summary) =
        build_point_route_file(records.clone(), 16 * 1024, wire_identity()).unwrap();
    let point_plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let (run, sort_plan) = external_run_for(&records);
    let mut cursor =
        PointRouteExternalRunCursor::open(Arc::new(WireBytesSource(run.clone())), sort_plan)
            .unwrap();
    assert_eq!(cursor.record_count(), records.len() as u64);
    let actual = write_point_route_sorted_cursor(
        std::io::Cursor::new(Vec::new()),
        &mut cursor,
        16 * 1024,
        wire_identity(),
        point_plan,
    )
    .unwrap();
    assert_eq!(actual.summary, expected_summary);
    assert_eq!(actual.output.into_inner(), expected);

    let mut damaged = run;
    let middle = damaged.len() / 2;
    damaged[middle] ^= 1;
    assert!(
        PointRouteExternalRunCursor::open(Arc::new(WireBytesSource(damaged)), sort_plan).is_err()
    );

    let wrong_plan = SortPlan::build(
        SourceShape {
            key_bytes: sort_plan.shape.key_bytes + 1,
            ..sort_plan.shape
        },
        sort_plan.policy,
    )
    .unwrap();
    assert!(
        PointRouteExternalRunCursor::open(
            Arc::new(WireBytesSource(external_run_for(&records).0)),
            wrong_plan
        )
        .is_err()
    );
}

#[test]
fn seekable_emitter_is_bounded_reports_summary_and_is_consume_once() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (expected, expected_summary) =
        build_point_route_file(records.clone(), 16 * 1024, wire_identity()).unwrap();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut emitter =
        PointRouteSeekableEmitter::new(cursor_for(&records), 16 * 1024, wire_identity(), plan)
            .unwrap();
    assert_eq!(emitter.maximum_bytes(), plan.final_bytes_upper_bound);
    assert_eq!(emitter.summary(), None);

    let mut output = std::io::Cursor::new(Vec::new());
    emitter.emit(&mut output).unwrap();
    assert_eq!(emitter.summary(), Some(expected_summary));
    assert_eq!(output.into_inner(), expected);

    let mut second_output = std::io::Cursor::new(Vec::new());
    assert_eq!(
        emitter.emit(&mut second_output).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert!(second_output.into_inner().is_empty());

    let mut failing_cursor = cursor_for(&records);
    failing_cursor.fail_at = Some(0);
    let mut failed =
        PointRouteSeekableEmitter::new(failing_cursor, 16 * 1024, wire_identity(), plan).unwrap();
    assert_eq!(
        failed
            .emit(&mut std::io::Cursor::new(Vec::new()))
            .unwrap_err()
            .code,
        "TEST_CURSOR_FAILURE"
    );
    assert_eq!(
        failed
            .emit(&mut std::io::Cursor::new(Vec::new()))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn cursor_failure_and_wire_order_violation_fail_closed() {
    let records = (0..20)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut failed = cursor_for(&records);
    failed.fail_at = Some(7);
    assert_eq!(
        write_point_route_sorted_cursor(
            std::io::Cursor::new(Vec::new()),
            &mut failed,
            16 * 1024,
            wire_identity(),
            plan,
        )
        .unwrap_err()
        .code,
        "TEST_CURSOR_FAILURE"
    );

    let mut reversed_records = records;
    reversed_records.reverse();
    assert_eq!(
        write_point_route_sorted_cursor(
            std::io::Cursor::new(Vec::new()),
            &mut cursor_for(&reversed_records),
            16 * 1024,
            wire_identity(),
            plan,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn local_workspace_publishes_scrubs_and_reopens_point_route_without_buffering_it() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let maximum_node_bytes = 16 * 1024;
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        maximum_node_bytes,
    )
    .unwrap();
    let producer = PointRouteWorkspaceProducer {
        records: records.clone(),
        maximum_node_bytes,
        identity: wire_identity(),
        plan,
    };
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let key = cognivium_index_api::ArtifactKey {
        index_id: IndexId::parse("point-route-workspace").unwrap(),
        generation: Generation(1),
    };
    let published = store
        .publish_workspace(
            cognivium_index_api::ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 3 },
                key: key.clone(),
                provider: ProviderId::parse("builtin.vector.point-route-test").unwrap(),
                descriptor_digest: Digest::blake3(b"point-route-descriptor"),
                config_digest: Digest::blake3(b"point-route-config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(5_000),
                    delta_seq: CommitSeq(5_000),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            Box::new(producer),
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 1);
    assert_eq!(published.workspace.scratch_peak_entries, 1);
    assert_eq!(published.workspace.scratch_write_calls, 1);
    assert_eq!(published.workspace.scratch_remove_calls, 1);
    assert_eq!(published.workspace.final_write_calls, 1);
    assert_eq!(published.output.verification.checked_entries, 5_000);
    assert!(!published.output.verification.full_artifact);

    let snapshot = store
        .open_range(&key, &published.manifest.manifest_digest)
        .unwrap();
    let file = snapshot.files.get("point-route.bin").unwrap();
    let index = PointRouteIndex::open(
        file.source.clone(),
        maximum_node_bytes,
        wire_identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    let keys = [records[17].key.clone(), records[4_999].key.clone()];
    let mut query_budget = ResourceBudget::new(
        keys.len(),
        file.metadata.bytes,
        Deadline::after(Duration::from_secs(10)),
    );
    let located = index.locate(&keys, &mut query_budget).unwrap();
    assert_eq!(located[0], Some(records[17].locator));
    assert_eq!(located[1], Some(records[4_999].locator));
}

#[test]
fn encrypted_workspace_preserves_real_point_route_backlinks_and_queries() {
    let records = (0..5_000)
        .map(|index| wire_record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let maximum_node_bytes = 16 * 1024;
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        maximum_node_bytes,
    )
    .unwrap();
    let producer = PointRouteWorkspaceProducer {
        records: records.clone(),
        maximum_node_bytes,
        identity: wire_identity(),
        plan,
    };
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = crate::encrypted_test_support::store(root.path());
    let key = cognivium_index_api::ArtifactKey {
        index_id: IndexId::parse("encrypted-point-route-workspace").unwrap(),
        generation: Generation(1),
    };
    let published = store
        .publish_workspace(
            cognivium_index_api::ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 3 },
                key: key.clone(),
                provider: ProviderId::parse("builtin.vector.point-route-test").unwrap(),
                descriptor_digest: Digest::blake3(b"point-route-descriptor"),
                config_digest: Digest::blake3(b"point-route-config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(5_000),
                    delta_seq: CommitSeq(5_000),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            Box::new(producer),
        )
        .unwrap();
    assert_eq!(published.publication.logical_body().files.len(), 1);
    assert_eq!(published.workspace.scratch_write_calls, 1);
    assert_eq!(published.workspace.scratch_remove_calls, 1);
    assert_eq!(published.output.verification.checked_entries, 5_000);

    let snapshot = store
        .open_range(&key, published.publication.encrypted_manifest_digest())
        .unwrap();
    let file = snapshot.files.get("point-route.bin").unwrap();
    let index = PointRouteIndex::open(
        file.source.clone(),
        maximum_node_bytes,
        wire_identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    let keys = [records[17].key.clone(), records[4_999].key.clone()];
    let mut query_budget = ResourceBudget::new(
        keys.len(),
        file.metadata.bytes,
        Deadline::after(Duration::from_secs(10)),
    );
    let located = index.locate(&keys, &mut query_budget).unwrap();
    assert_eq!(located[0], Some(records[17].locator));
    assert_eq!(located[1], Some(records[4_999].locator));
}
