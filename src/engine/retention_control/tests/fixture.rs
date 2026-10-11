//! Actual public lifecycle preparation shared by physical inspection tests.
use super::*;
use crate::model::{ResourcePayload, ResourceWriteRequest};
use cognivium_retention_control_api::{
    RetentionBuildRequest, RetentionRegisterRequest, RetentionSwitchRequest,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

pub(crate) fn manage() -> RetentionManageScope {
    RetentionManageScope::new("inspection-admin", 7, [8; 32]).unwrap()
}

pub(crate) fn ready(count: u64, retained: bool) -> (tempfile::TempDir, Arc<Database>) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Arc::new(Database::open(test_config::bounded_database_fixture(root.path())).unwrap());
    db.upsert_resource(
        "tenant-a",
        "inspection-seed",
        &ResourceWriteRequest {
            id: Some("inspection-artifact".into()),
            payload: ResourcePayload::Artifact {
                uri: "urn:inspection-artifact".into(),
                content_digest: "sha256:inspection00000000".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: retained.then(|| "standard".into()),
                retention_until: retained.then_some(5000),
                legal_hold: false,
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    for generation in 1..=count {
        register(&db, generation);
        db.build_retention_generation(
            "system",
            generation,
            &format!("inspection-build-{generation}"),
            &RetentionBuildRequest::default(),
            &manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    }
    (root, db)
}

pub(crate) fn register(db: &Database, generation: u64) {
    let request: RetentionRegisterRequest =
        serde_json::from_str(r#"{"provider":"retention.paged","options":{"version":1}}"#).unwrap();
    let receipt = db
        .register_retention_generation(
            "system",
            &format!("inspection-register-{generation}"),
            &request,
            &manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(receipt.view().generation, generation);
}

pub(crate) fn activate(db: &Database, generation: u64, previous: Option<u64>) {
    db.activate_retention_generation(
        "system",
        &format!("inspection-activate-{generation}"),
        &RetentionSwitchRequest {
            generation,
            expected_active: previous,
            limits: Default::default(),
        },
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap();
}

pub(crate) fn namespace_bytes(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn visit(root: &Path, path: &Path, result: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            assert!(!kind.is_symlink());
            let name = path.strip_prefix(root).unwrap().to_owned();
            if kind.is_dir() {
                result.insert(name, None);
                visit(root, &path, result);
            } else {
                assert!(kind.is_file());
                result.insert(name, Some(std::fs::read(path).unwrap()));
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(root, root, &mut result);
    result
}

pub(crate) fn pin_generation(
    db: &Database,
    root: &Path,
    generation: u64,
) -> cognivium_index_api::ArtifactRangeSnapshot {
    use cognivium_index_api::{ArtifactKey, ArtifactStore};
    use cognivium_index_artifact_local::LocalArtifactStore;
    use cognivium_types::IndexId;
    let digest = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .manifest_digest;
    LocalArtifactStore::open(root.join("index-artifacts"))
        .unwrap()
        .open_range(
            &ArtifactKey {
                index_id: IndexId::parse("retention").unwrap(),
                generation: Generation(generation),
            },
            &digest,
        )
        .unwrap()
}

pub(crate) fn claim_generation(
    db: &Database,
    generation: u64,
) -> cognivium_common::Result<Box<dyn cognivium_index_api::ArtifactReclamationClaim + '_>> {
    use cognivium_index_api::{ArtifactKey, ArtifactStore};
    let record = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap();
    db.artifact_store.claim_reclamation(
        &ArtifactKey {
            index_id: cognivium_types::IndexId::parse("retention").unwrap(),
            generation: Generation(generation),
        },
        &record.artifact.unwrap().manifest_digest,
        &mut ResourceBudget::new(
            1000,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(5)),
        ),
    )
}
