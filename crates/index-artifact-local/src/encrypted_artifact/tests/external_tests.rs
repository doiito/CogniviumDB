use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use cognivium_index_api::memory::{IndexMemoryEstimate, index_delta_memory_bytes};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, DeltaOperation, ExternalBuildPlan,
    ExternalBuildReceipt, ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    IndexDelta, IndexDeltaSource, IndexVerificationReport,
};
use cognivium_types::{ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct BytesEmitter {
    bytes: Vec<u8>,
    maximum: u64,
}

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        for chunk in self.bytes.chunks(7_919) {
            output
                .write_all(chunk)
                .map_err(|error| StableError::new("TEST_EXTERNAL_IO", error.to_string()))?;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct DeltaSource {
    shape: ExternalBuildSourceShape,
    records: std::vec::IntoIter<IndexDelta>,
    next_calls: Arc<AtomicUsize>,
}

impl IndexDeltaSource for DeltaSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        self.next_calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.records.next())
    }
}

#[derive(Clone, Copy, Debug)]
enum BuilderMode {
    Success,
    StopEarly,
    BadReceipt,
}

#[derive(Debug)]
struct Builder {
    mode: BuilderMode,
    marker: Vec<u8>,
    calls: Arc<AtomicUsize>,
}

impl ExternalIndexBuilder for Builder {
    fn build(
        self: Box<Self>,
        watermark: IndexWatermark,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let scratch_bytes = self.marker.repeat(3_719);
        let scratch = workspace.write_scratch(&mut BytesEmitter {
            maximum: scratch_bytes.len() as u64,
            bytes: scratch_bytes.clone(),
        })?;
        let mut scratch_readback = vec![0; scratch_bytes.len()];
        scratch
            .source
            .read_exact_at(0, &mut scratch_readback)
            .map_err(|error| StableError::new("TEST_EXTERNAL_IO", error.to_string()))?;
        if scratch_readback != scratch_bytes {
            return Err(StableError::new(
                "TEST_EXTERNAL_IO",
                "encrypted external scratch readback changed",
            ));
        }
        workspace.remove_scratch(scratch.id)?;

        let mut source_records = 0_u64;
        let mut source_bytes = 0_u64;
        while let Some(delta) = source.next()? {
            source_records += 1;
            source_bytes = source_bytes
                .checked_add(index_delta_memory_bytes(&delta)?)
                .ok_or_else(|| StableError::new("TEST_EXTERNAL_LIMIT", "source bytes overflow"))?;
            if matches!(self.mode, BuilderMode::StopEarly) {
                break;
            }
        }

        let data_bytes = self.marker.repeat(2);
        let meta_bytes = b"{\"encrypted\":true}".to_vec();
        let data = workspace.write_final(
            "data.bin",
            &mut BytesEmitter {
                maximum: data_bytes.len() as u64,
                bytes: data_bytes.clone(),
            },
        )?;
        let meta = workspace.write_final(
            "meta.json",
            &mut BytesEmitter {
                maximum: meta_bytes.len() as u64,
                bytes: meta_bytes.clone(),
            },
        )?;
        for (name, expected) in [("data.bin", data_bytes), ("meta.json", meta_bytes)] {
            let reopened = workspace.open_final(name)?;
            let mut actual = vec![0; expected.len()];
            reopened
                .source
                .read_exact_at(0, &mut actual)
                .map_err(|error| StableError::new("TEST_EXTERNAL_IO", error.to_string()))?;
            if actual != expected {
                return Err(StableError::new(
                    "TEST_EXTERNAL_IO",
                    "encrypted external final readback changed",
                ));
            }
        }
        let mut receipt = ExternalBuildReceipt {
            source_snapshot: source.shape().snapshot,
            source_records,
            source_bytes,
            output_records: source_records,
            spill_runs: 1,
            merge_passes: 1,
            scratch_peak_bytes: scratch.bytes,
            scratch_peak_entries: 1,
            final_bytes: data.bytes + meta.bytes,
            final_file_count: 2,
            run_chain_digest: scratch.digest,
        };
        if matches!(self.mode, BuilderMode::BadReceipt) {
            receipt.source_records = receipt.source_records.saturating_add(1);
        }
        Ok(ExternalIndexBuildOutput {
            watermark: source.shape().validate_watermark(watermark)?,
            verification: IndexVerificationReport {
                checked_files: 2,
                checked_entries: source_records,
                exact_samples: source_records as u32,
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

fn delta(sequence: u64, id: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: cognivium_types::CommitSeq(sequence),
        tenant: TenantId::parse("tenant-external").unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: Some(vec![1.0, 2.0]),
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn source() -> (DeltaSource, Arc<AtomicUsize>) {
    let records = vec![delta(9, "a"), delta(9, "b")];
    let maximum_input_bytes = records
        .iter()
        .map(index_delta_memory_bytes)
        .try_fold(0_u64, |total, value| {
            total.checked_add(value?).ok_or_else(|| {
                StableError::new("TEST_EXTERNAL_LIMIT", "source shape bytes overflow")
            })
        })
        .unwrap();
    let maximum_record_bytes = records
        .iter()
        .map(|delta| index_delta_memory_bytes(delta).unwrap())
        .max()
        .unwrap();
    let next_calls = Arc::new(AtomicUsize::new(0));
    (
        DeltaSource {
            shape: ExternalBuildSourceShape {
                snapshot: cognivium_types::CommitSeq(9),
                maximum_records: records.len() as u64,
                maximum_input_bytes,
                maximum_record_bytes,
                maximum_text_bytes: 0,
            },
            records: records.into_iter(),
            next_calls: next_calls.clone(),
        },
        next_calls,
    )
}

fn plan() -> ExternalBuildPlan {
    ExternalBuildPlan {
        memory: IndexMemoryEstimate::new(256 * 1024, 0).unwrap(),
        run_memory_bytes: 128 * 1024,
        maximum_scratch_bytes: 512 * 1024,
        maximum_workspace_bytes: 1024 * 1024,
        maximum_scratch_entries: 4,
        maximum_final_bytes: 512 * 1024,
        final_file_count: 2,
        fan_in: 2,
        maximum_runs: 4,
        maximum_merge_passes: 2,
    }
}

fn builder(
    mode: BuilderMode,
    marker: &[u8],
    calls: Arc<AtomicUsize>,
) -> Box<dyn ExternalIndexBuilder> {
    Box::new(Builder {
        mode,
        marker: marker.to_vec(),
        calls,
    })
}

#[test]
fn encrypted_external_consumes_source_and_publishes_ciphertext_only() {
    let directory = tempfile::tempdir().unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(Provider::default());
    let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
    let encryption_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        load_memory.clone(),
        encryption_memory.clone(),
        provider.clone(),
        root_config(),
    )
    .unwrap();
    let marker = b"encrypted-external-plaintext-marker";
    let (mut source, next_calls) = source();
    let builder_calls = Arc::new(AtomicUsize::new(0));
    let prepared = store
        .publish_external_for_catalog(
            seed(),
            &mut source,
            plan(),
            builder(BuilderMode::Success, marker, builder_calls.clone()),
        )
        .unwrap();
    assert_eq!(builder_calls.load(Ordering::Relaxed), 1);
    assert_eq!(next_calls.load(Ordering::Relaxed), 3);
    assert_eq!(prepared.output().receipt.source_records, 2);
    assert_eq!(prepared.workspace().scratch_remove_calls, 1);
    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 3);
    let outer = prepared.receipt().encrypted_manifest_digest().clone();
    let logical = prepared.receipt().logical_manifest_digest().clone();
    let generation = store.store.generation_path(&key()).unwrap();
    for name in ["data.bin", "meta.json"] {
        let physical = std::fs::read(generation.join(name)).unwrap();
        assert!(!physical.windows(marker.len()).any(|part| part == marker));
    }
    let (output, usage) = prepared.begin_catalog_commit();
    assert_eq!(usage.final_written_bytes, output.receipt.final_bytes);

    let snapshot = store.open_range(&key(), &outer).unwrap();
    assert_eq!(snapshot.manifest.manifest_digest, logical);
    assert_eq!(snapshot.files.len(), 2);
    let expected_data = marker.repeat(2);
    let mut data = vec![0; expected_data.len()];
    snapshot.files["data.bin"]
        .source
        .read_exact_at(0, &mut data)
        .unwrap();
    assert_eq!(data, expected_data);
    drop(snapshot);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(encryption_memory.usage().used, 0);
}

#[test]
fn encrypted_external_capacity_refusal_precedes_source_builder_and_kms() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let provider = Arc::new(Provider::default());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let store = EncryptedLocalArtifactStore::open_writable_with_resources(
        &artifact_root,
        governor.clone(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        SharedMemoryBudget::new(16 * 1024 * 1024),
        provider.clone(),
        root_config(),
    )
    .unwrap()
    .with_capacity_emergency_reserve_bytes(1);
    let held = governor
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let (mut source, next_calls) = source();
    let builder_calls = Arc::new(AtomicUsize::new(0));
    let error = store
        .publish_external(
            seed(),
            &mut source,
            plan(),
            builder(
                BuilderMode::Success,
                b"never-written",
                builder_calls.clone(),
            ),
        )
        .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert_eq!(next_calls.load(Ordering::Relaxed), 0);
    assert_eq!(builder_calls.load(Ordering::Relaxed), 0);
    assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
    assert!(!store.store.generation_path(&key()).unwrap().exists());
    drop(held);
}

#[test]
fn encrypted_external_contract_failures_leave_no_generation_or_staging() {
    for mode in [BuilderMode::StopEarly, BuilderMode::BadReceipt] {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(16 * 1024 * 1024),
            Arc::new(Provider::default()),
            root_config(),
        )
        .unwrap();
        let (mut source, _) = source();
        let error = store
            .publish_external(
                seed(),
                &mut source,
                plan(),
                builder(
                    mode,
                    b"contract-private-marker",
                    Arc::new(AtomicUsize::new(0)),
                ),
            )
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_EXTERNAL_BUILD_CONTRACT");
        assert!(!store.store.generation_path(&key()).unwrap().exists());
        assert!(
            std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-"))
        );
    }
}
