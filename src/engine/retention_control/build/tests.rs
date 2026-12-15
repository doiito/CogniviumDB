use super::session::{BuildSession, BuildStart};
use super::*;
use crate::Error;
use crate::engine::{retention_catalog_tests, test_config};
use crate::model::{ResourcePayload, ResourceWriteRequest};
use cognivium_common::{ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_retention_control_api::{
    RetentionFailRequest, RetentionLifecycleState, RetentionRegisterRequest,
};
use cognivium_types::{CommitSeq, Generation, IndexId};
use std::{collections::BTreeMap, time::Duration};

mod admission;
mod deadline;
#[cfg(feature = "fault-injection")]
mod faults;
mod lifecycle;
#[cfg(target_os = "linux")]
mod paired_perf;
#[cfg(all(unix, feature = "fault-injection"))]
mod process;
mod publication_policy;

fn scope() -> RetentionManageScope {
    RetentionManageScope::new("build-admin", 7, [5; 32]).unwrap()
}
fn request() -> RetentionBuildRequest {
    RetentionBuildRequest {
        deadline_ms: 30_000,
        ..Default::default()
    }
}
fn resource(id: &str, retained: bool) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: retained.then(|| "standard".into()),
            retention_until: retained.then_some(5000),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}
fn fixture(retained: bool) -> (tempfile::TempDir, Database) {
    fixture_with_sync(retained, None)
}
fn sync_config(root: &std::path::Path, participants: Option<usize>) -> crate::DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(root);
    config.retention_runtime.build_sync_participants = participants;
    config
}
fn fixture_with_sync(retained: bool, participants: Option<usize>) -> (tempfile::TempDir, Database) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(sync_config(root.path(), participants)).unwrap();
    db.upsert_resource("tenant", "seed", &resource("original", retained))
        .unwrap();
    let register: RetentionRegisterRequest = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
    )
    .unwrap();
    drop(
        db.register_retention_generation(
            "system",
            "registered",
            &register,
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    (root, db)
}
fn build(
    db: &Database,
    key: &str,
) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
    db.build_retention_generation(
        "system",
        1,
        key,
        &request(),
        &scope(),
        Deadline::unbounded(),
    )
}
fn pending<'a>(
    db: &'a Database,
    scope: &'a RetentionManageScope,
    key: &'a str,
) -> Box<BuildSession<'a>> {
    match db
        .begin_retention_build("system", 1, key, request(), scope, Deadline::unbounded())
        .unwrap()
    {
        BuildStart::Pending(session) => session,
        BuildStart::Replay(_) => panic!("unexpected replay"),
    }
}
fn record(db: &Database) -> RetentionGenerationRecord {
    db.state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap()
}
fn control_memory(db: &Database) -> SharedMemoryBudget {
    db.retention_read_memory.clone()
}
fn key() -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(1),
    }
}
fn fail(db: &Database) {
    drop(
        db.fail_retention_generation(
            "system",
            1,
            "failed",
            &RetentionFailRequest {
                failure_code: "BUILD_FAILED".into(),
                deadline_ms: 30_000,
            },
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
}
fn durable(db: &Database) -> serde_json::Value {
    let state = db.state.read().unwrap();
    serde_json::json!({ "head":state.commit_seq,"audits":state.delivery.audits,"outbox":state.delivery.outbox,"receipts":state.resource.integration_idempotency.iter().collect::<Vec<_>>() })
}
fn open_base(
    db: &Database,
    ready: &RetentionGenerationRecord,
) -> cognivium_retention_runtime::OpenedRetentionProvider {
    let deadline = Deadline::after(Duration::from_secs(30));
    let binding = ready.artifact.as_ref().unwrap();
    db.retention_runtime
        .factory_registry()
        .prepare_open(cognivium_retention_runtime::RetentionOpenRequest {
            descriptor: &ready.descriptor,
            provider_config: &ready.provider_config,
            base_seq: ready.target_seq,
            delta: db.config.retention_runtime.delta(),
            deadline,
        })
        .unwrap()
        .open(
            &db.artifact_store,
            cognivium_retention_runtime::RetentionArtifactOpenBinding {
                manifest_digest: &binding.manifest_digest,
                total_bytes: binding.total_bytes,
                authority: &binding.authority,
                verification: &binding.verification,
            },
            &mut ResourceBudget::new(1_000_000, 1024 * 1024 * 1024, deadline),
        )
        .unwrap()
}
