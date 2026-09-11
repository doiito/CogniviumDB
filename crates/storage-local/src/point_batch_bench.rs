//! Opt-in persistent-filesystem A/B for the production snapshot point-batch path.
use std::fs;
use std::path::Path;
use std::time::Instant;

use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::ColumnarLimits;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

use crate::{LocalStorage, LocalStorageConfig};

const RECORDS: usize = 4_096;
const PAYLOAD_BYTES: usize = 512;
const SAMPLES: usize = 30;

#[derive(Clone, Copy)]
enum Distribution {
    Dense,
    Sparse,
}

impl Distribution {
    const fn name(self) -> &'static str {
        match self {
            Self::Dense => "dense",
            Self::Sparse => "sparse",
        }
    }
}

#[derive(Clone, Copy, Default)]
struct ReadEvidence {
    source_calls: u64,
    source_bytes: u64,
    metadata_calls: u64,
    metadata_bytes: u64,
    payload_pages: u64,
    payload_extents: u64,
    payload_bytes: u64,
}

impl ReadEvidence {
    fn between(
        before: &crate::StorageMaintenanceSnapshot,
        after: &crate::StorageMaintenanceSnapshot,
    ) -> Self {
        Self {
            source_calls: after.source_read_calls - before.source_read_calls,
            source_bytes: after.source_read_bytes - before.source_read_bytes,
            metadata_calls: after.lazy_metadata_read_calls - before.lazy_metadata_read_calls,
            metadata_bytes: after.lazy_metadata_read_bytes - before.lazy_metadata_read_bytes,
            payload_pages: after.lazy_payload_read_pages - before.lazy_payload_read_pages,
            payload_extents: after.lazy_payload_read_extents - before.lazy_payload_read_extents,
            payload_bytes: after.lazy_payload_read_bytes - before.lazy_payload_read_bytes,
        }
    }

    fn add(&mut self, value: Self) {
        self.source_calls = self.source_calls.saturating_add(value.source_calls);
        self.source_bytes = self.source_bytes.saturating_add(value.source_bytes);
        self.metadata_calls = self.metadata_calls.saturating_add(value.metadata_calls);
        self.metadata_bytes = self.metadata_bytes.saturating_add(value.metadata_bytes);
        self.payload_pages = self.payload_pages.saturating_add(value.payload_pages);
        self.payload_extents = self.payload_extents.saturating_add(value.payload_extents);
        self.payload_bytes = self.payload_bytes.saturating_add(value.payload_bytes);
    }

    fn json(self) -> Value {
        json!({"source_calls":self.source_calls,"source_bytes":self.source_bytes,
            "metadata_calls":self.metadata_calls,"metadata_bytes":self.metadata_bytes,
            "payload_pages":self.payload_pages,"payload_extents":self.payload_extents,
            "payload_bytes":self.payload_bytes})
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_POINT_BATCH_REPORT and persistent COGNIVIUM_POINT_BATCH_ROOT"]
fn persistent_point_batch_ab() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_POINT_BATCH_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_POINT_BATCH_REPORT").unwrap();
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    environment["cache_state"] = json!(
        "alternating warm reads after deterministic setup; no cache drop or physical-HDD claim"
    );
    let mut cases = Vec::new();
    for distribution in [Distribution::Dense, Distribution::Sparse] {
        for ids in [1usize, 16, 128, 1_024] {
            cases.push(run_case(&root, distribution, ids));
        }
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-storage-point-batch-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "records":RECORDS,
            "payload_bytes":PAYLOAD_BYTES,
            "samples_per_mode":SAMPLES,
            "timed_scope":"production SnapshotReader result construction; setup, metrics snapshots and hashing excluded",
            "invariants":"identical ordered owned rows; bounded batch; no application decoded-row cache; sparse page gaps are not read",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn run_case(root: &Path, workload: Distribution, count: usize) -> Value {
    let directory = tempfile::Builder::new()
        .prefix(&format!("point-batch-{}-{count}-", workload.name()))
        .tempdir_in(root)
        .unwrap();
    let config = LocalStorageConfig {
        columnar: ColumnarLimits {
            row_group_rows: 2_048,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    let mutations = (0..RECORDS)
        .map(|index| Mutation {
            resource_id: id(index),
            type_url: "point.batch.bench".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: payload(index),
        })
        .collect();
    let prepared = storage.prepare(&MutationBatch { mutations }).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let ids = (0..count)
        .map(|ordinal| match workload {
            Distribution::Dense => ordinal,
            Distribution::Sparse => ordinal * (RECORDS / count),
        })
        .map(id)
        .collect::<Vec<_>>();
    let mut elapsed = [Vec::new(), Vec::new()];
    let mut evidence = [ReadEvidence::default(), ReadEvidence::default()];
    let mut process_calls = [0u64; 2];
    let mut physical_bytes = [0u64; 2];
    let mut digests = [blake3::Hasher::new(), blake3::Hasher::new()];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let before = storage.maintenance_snapshot().unwrap();
            let process_before = process_io_counters();
            let started = Instant::now();
            let rows = if mode == 0 {
                ids.iter()
                    .map(|id| snapshot.get_row(id))
                    .collect::<cognivium_common::Result<Vec<_>>>()
                    .unwrap()
            } else {
                snapshot.get_rows(&ids).unwrap()
            };
            elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
            let process_after = process_io_counters();
            let after = storage.maintenance_snapshot().unwrap();
            evidence[mode].add(ReadEvidence::between(&before, &after));
            if let (Some(before), Some(after)) = (process_before, process_after) {
                process_calls[mode] = process_calls[mode]
                    .saturating_add(after.read_write_calls[0] - before.read_write_calls[0]);
                physical_bytes[mode] = physical_bytes[mode]
                    .saturating_add(after.storage_bytes[0] - before.storage_bytes[0]);
            }
            assert_eq!(rows.len(), ids.len());
            for (expected, row) in ids.iter().zip(rows) {
                let row = row.unwrap();
                assert_eq!(&row.resource_id, expected);
                assert_eq!(row.payload, payload(index(expected)));
                digests[mode].update(row.resource_id.as_str().as_bytes());
                digests[mode].update(&row.payload);
            }
        }
    }
    assert_eq!(digests[0].finalize(), digests[1].finalize());
    if matches!(workload, Distribution::Dense) && count >= 16 {
        assert_eq!(evidence[0].metadata_calls, (SAMPLES * count) as u64);
        assert_eq!(evidence[1].metadata_calls, SAMPLES as u64);
    }
    let relative = paired_change_ci95(&elapsed[0], &elapsed[1]);
    if matches!(workload, Distribution::Dense) && count >= 128 {
        assert!(relative["upper"].as_f64().unwrap() < 0.0);
    }
    json!({
        "distribution":workload.name(),"ids_per_operation":count,
        "repeated":{"latency":distribution(&elapsed[0]),"read":evidence[0].json(),
            "process_read_calls":process_calls[0],"process_physical_read_bytes":physical_bytes[0]},
        "batch":{"latency":distribution(&elapsed[1]),"read":evidence[1].json(),
            "process_read_calls":process_calls[1],"process_physical_read_bytes":physical_bytes[1]},
        "batch_relative_change_ci95":relative,
        "result_digest":digests[0].finalize().to_hex().as_str(),
    })
}

fn id(index: usize) -> ResourceId {
    ResourceId::parse(format!("point-{index:08}")).unwrap()
}

fn index(id: &ResourceId) -> usize {
    id.as_str()[6..].parse().unwrap()
}

fn payload(index: usize) -> Vec<u8> {
    let mut bytes = vec![(index % 251) as u8; PAYLOAD_BYTES];
    bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
    bytes
}
