//! Real public producer and both encrypted key-inspection entry points.
use super::*;
use cognivium_common::Digest;
use cognivium_envelope_crypto::ObjectKind;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

mod concurrency;
mod historical;
mod limits;

fn prepared(participants: Option<usize>) -> Fixture {
    let f = Fixture::new(false, participants, false);
    let registered =
        f.db.register_retention_generation(
            "system",
            "key-audit-register",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(registered.view().generation, 1);
    drop(registered);
    let built =
        f.db.build_retention_generation(
            "system",
            1,
            "key-audit-build",
            &build(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    let record =
        f.db.runtime
            .test_integration_record(built.view().commit_seq)
            .unwrap();
    let crate::model::IntegrationOperation::PublishRetentionGeneration { generation } =
        record.operation
    else {
        panic!("actual Ready operation");
    };
    let binding = generation
        .artifact
        .as_ref()
        .unwrap()
        .encryption
        .as_ref()
        .unwrap();
    let physical = cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding::new(
        binding.format_version,
        binding.encrypted_manifest_digest.clone(),
    )
    .unwrap();
    let store = f.db.runtime.test_retention_artifact_store().unwrap();
    let opened = store
        .open_range_bound(
            &cognivium_index_api::ArtifactKey {
                index_id: cognivium_types::IndexId::parse(
                    crate::engine::retention_runtime::RETENTION_ARTIFACT_INDEX_ID,
                )
                .unwrap(),
                generation: generation.descriptor.generation,
            },
            &physical,
        )
        .unwrap();
    assert_eq!(opened.manifest.body.files.len(), 8);
    drop((opened, built));
    f
}

pub(super) fn tree(root: &Path) -> BTreeMap<PathBuf, Digest> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Digest>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    Digest::blake3(&std::fs::read(path).unwrap()),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

#[test]
fn public_ready_audit_and_read_only_inspection_preserve_original_some_artifacts() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = prepared(participants);
        let head = f.db.commit_seq().unwrap();
        let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
        let baseline = parent.usage().used;
        let outputs = f.provider.outputs.load(Ordering::SeqCst);
        let wal = f.provider.wal.load(Ordering::SeqCst);
        let payload = Arc::new(AtomicUsize::new(0));
        let observed = payload.clone();
        f.provider.set(move |context, generate| {
            if !generate && context[64] == ObjectKind::Index as u8 {
                observed.fetch_add(1, Ordering::SeqCst);
            }
        });
        let files = tree(&f.config.data_dir);
        let report = f.db.key_dependency_snapshot().unwrap();
        assert_eq!(report.snapshot_seq, head);
        assert_eq!(
            (
                report.index_historical_generations,
                report.index_historical_files,
                report.retention_historical_generations,
                report.retention_historical_files
            ),
            (0, 0, 0, 0)
        );
        assert!(report.external_backup_attestation_required);
        let json = serde_json::to_value(report).unwrap();
        assert!(
            json.as_object()
                .unwrap()
                .values()
                .all(|v| v.is_u64() || v.is_boolean())
        );
        assert_eq!(parent.usage().used, baseline);
        assert_eq!(tree(&f.config.data_dir), files);
        assert_eq!(payload.load(Ordering::SeqCst), 0);
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        drop(f.db);
        let closed = tree(&config.data_dir);
        let inspected =
            EncryptedDatabase::inspect_key_dependencies(config.clone(), runtime.clone()).unwrap();
        assert_eq!(inspected, report);
        assert_eq!(tree(&config.data_dir), closed);
        assert_eq!(payload.load(Ordering::SeqCst), 8);
        assert_eq!(f.provider.outputs.load(Ordering::SeqCst), outputs);
        assert_eq!(f.provider.wal.load(Ordering::SeqCst), wal);
        let reopened = EncryptedDatabase::open(config, runtime).unwrap();
        let replay = reopened
            .build_retention_generation(
                "system",
                1,
                "key-audit-build",
                &build(),
                &scope(),
                Deadline::unbounded(),
            )
            .unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(reopened.commit_seq().unwrap(), head);
        eprintln!(
            "ENCRYPTED_RETENTION_KEY_AUDIT {}",
            serde_json::json!({"participants":participants,"head":head,"current_key_only":true,"readonly_unchanged":true,"live_metadata_payload_kms":0,"readonly_header_unwraps":8})
        );
    }
}
