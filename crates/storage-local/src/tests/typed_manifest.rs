use std::fs;
use std::sync::Arc;

use cognivium_common::{Digest, Result};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_api::{MutationOperation, StorageEngine};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, TypedColumnProjector, TypedColumnValue, TypedField, TypedProjectionSchema,
    TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};
use cognivium_types::{CommitSeq, ResourceId};

use super::publish;
use crate::manifest::TypedProjectionEligibility;
use crate::{LocalStorage, LocalStorageConfig, StorageResources};

#[derive(Debug)]
struct ByteProjector {
    key: TypedProjectorKey,
}

impl TypedColumnProjector for ByteProjector {
    fn key(&self) -> TypedProjectorKey {
        self.key
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(
            source.payload.first().copied().unwrap_or_default().into(),
        )));
        Ok(())
    }
}

fn typed_codecs(projector_id: u32, generation: u64) -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    let key = TypedProjectorKey::new(projector_id, 1);
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(ByteProjector { key }))
        .unwrap();
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                701,
                1,
                generation,
                key,
                "typed.manifest",
                1,
                1,
                vec![TypedField {
                    field_id: 1,
                    name: "value".into(),
                    kind: TypedValueKind::UnsignedInteger,
                    nullable: false,
                    max_value_bytes: 8,
                }],
            )
            .unwrap(),
        )
        .unwrap();
    Arc::new(codecs)
}

fn resources(config: &LocalStorageConfig, codecs: Arc<ColumnCodecRegistry>) -> StorageResources {
    let isolated = StorageResources::isolated(config).unwrap();
    StorageResources::new_with_memory_domains(
        isolated.retained_memory().clone(),
        isolated.columnar_read_memory().clone(),
        isolated.metadata_memory().clone(),
        codecs,
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
}

#[test]
fn v6_binds_new_files_and_runtime_mismatch_only_disables_acceleration() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig::default();
    let codecs = typed_codecs(700, 1);
    let expected = Digest::from_blake3_bytes(codecs.typed_projections().digest());
    let storage = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, codecs.clone()),
    )
    .unwrap();
    let id = ResourceId::parse("typed-bound").unwrap();
    publish(
        &storage,
        1,
        &id,
        "typed.manifest",
        MutationOperation::Put,
        &[42],
    );
    storage.flush_delta().unwrap();
    {
        let state = storage.read_state().unwrap();
        assert_eq!(state.file_view.manifest.format_version, 6);
        assert_eq!(
            state.file_view.typed_projection_runs,
            vec![TypedProjectionEligibility::Eligible]
        );
        assert_eq!(
            state.file_view.manifest.runs[0]
                .file
                .typed_projection
                .as_ref()
                .unwrap()
                .registry_digest,
            expected
        );
    }
    storage.checkpoint(CommitSeq(1)).unwrap();
    {
        let state = storage.read_state().unwrap();
        assert_eq!(
            state.file_view.typed_projection_bases,
            vec![TypedProjectionEligibility::Eligible]
        );
        assert!(state.file_view.typed_projection_runs.is_empty());
        assert_eq!(
            state.file_view.manifest.bases[0]
                .file
                .typed_projection
                .as_ref()
                .unwrap()
                .registry_digest,
            expected
        );
    }
    drop(storage);

    let mismatched = typed_codecs(702, 2);
    let reopened = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, mismatched),
    )
    .unwrap();
    assert_eq!(
        reopened
            .read_state()
            .unwrap()
            .file_view
            .typed_projection_bases,
        vec![TypedProjectionEligibility::Unavailable]
    );
    assert_eq!(
        reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(vec![42])
    );
}

#[test]
fn unbound_old_run_and_bound_new_run_coexist_without_mvcc_loss() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig::default();
    let id = ResourceId::parse("mixed-generation").unwrap();
    let old = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(&old, 1, &id, "typed.manifest", MutationOperation::Put, &[1]);
    old.flush_delta().unwrap();
    drop(old);

    let codecs = typed_codecs(700, 1);
    let current = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, codecs),
    )
    .unwrap();
    publish(
        &current,
        2,
        &id,
        "typed.manifest",
        MutationOperation::Put,
        &[2],
    );
    current.flush_delta().unwrap();
    assert_eq!(
        current
            .read_state()
            .unwrap()
            .file_view
            .typed_projection_runs,
        vec![
            TypedProjectionEligibility::Unavailable,
            TypedProjectionEligibility::Eligible,
        ]
    );
    assert_eq!(
        current.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(vec![1])
    );
    assert_eq!(
        current.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
        Some(vec![2])
    );
}

#[test]
fn malformed_or_backported_typed_binding_fails_closed() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig::default();
    let codecs = typed_codecs(700, 1);
    let storage = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, codecs.clone()),
    )
    .unwrap();
    publish(
        &storage,
        1,
        &ResourceId::parse("corrupt-binding").unwrap(),
        "typed.manifest",
        MutationOperation::Put,
        &[1],
    );
    storage.flush_delta().unwrap();
    drop(storage);

    let path = directory.path().join("base/MANIFEST.json");
    let valid = fs::read(&path).unwrap();
    let mut wire: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    wire["runs"][0]["file"]["typed_projection"]["contract_version"] = 2.into();
    fs::write(&path, serde_json::to_vec_pretty(&wire).unwrap()).unwrap();
    assert_eq!(
        LocalStorage::open_with_resources(
            directory.path(),
            config.clone(),
            resources(&config, codecs.clone()),
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );

    let mut wire: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    wire["runs"][0]["file"]["typed_projection"]["registry_digest"]["value"] =
        "not-a-canonical-blake3-digest".into();
    fs::write(&path, serde_json::to_vec_pretty(&wire).unwrap()).unwrap();
    assert_eq!(
        LocalStorage::open_with_resources(
            directory.path(),
            config.clone(),
            resources(&config, codecs.clone()),
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );

    let mut wire: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    wire["format_version"] = 5.into();
    fs::write(&path, serde_json::to_vec_pretty(&wire).unwrap()).unwrap();
    assert_eq!(
        LocalStorage::open_with_resources(
            directory.path(),
            config.clone(),
            resources(&config, codecs),
        )
        .unwrap_err()
        .code,
        "STORAGE_CORRUPT"
    );
}
