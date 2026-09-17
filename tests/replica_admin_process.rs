use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use cognivium_common::Deadline;
use cognivium_replication_api::{LineageId, SourceId};
use cogniviumdb::engine::{Database, DatabaseConfig, ReplicationExportEncoding};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use cogniviumdb::{ReplicationExportRequest, ReplicationSourceEnableRequest};

fn persistent_parent() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&path).unwrap();
    path
}

fn observation(ordinal: u64) -> ObservationInput {
    let payload = format!("replica-admin-process-{ordinal}");
    ObservationInput {
        subject: format!("entity:{ordinal}"),
        predicate: "contains".into(),
        object: TypedValue::String(payload.clone()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:replica-admin:{ordinal}"),
            content_hash: cognivium_common::Digest::blake3(payload.as_bytes()).value,
            locator: format!("record:{ordinal}"),
            trust: 1.0,
        },
        text: payload,
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn run(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cognivium-replica-admin"))
        .args(arguments)
        .output()
        .unwrap()
}

fn success_json(output: Output) -> serde_json::Value {
    assert!(
        output.status.success(),
        "replica admin failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn backup_seed_package_install_verify_and_replay_are_process_safe() {
    let temporary = tempfile::Builder::new()
        .prefix("replica-admin-")
        .tempdir_in(persistent_parent())
        .unwrap();
    let source_path = temporary.path().join("source");
    let backup_path = temporary.path().join("backup");
    let replica_path = temporary.path().join("replica");
    let source = Database::open(DatabaseConfig::new(&source_path)).unwrap();
    source.ingest("tenant", "seed", observation(1)).unwrap();
    source.backup(&backup_path).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup_path.clone(),
            lineage_id: LineageId::parse("replica-admin-lineage").unwrap(),
            source_id: SourceId::parse("replica-admin-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source.ingest("tenant", "second", observation(2)).unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: Some(2),
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(std::time::Duration::from_secs(60)),
        )
        .unwrap()
        .unwrap();
    drop(source);

    let seed = success_json(run(&[
        "seed",
        "--replica-root",
        replica_path.to_str().unwrap(),
        "--backup",
        backup_path.to_str().unwrap(),
        "--lineage",
        "replica-admin-lineage",
        "--source",
        "replica-admin-source",
        "--term",
        "1",
    ]));
    assert_eq!(seed["schema_version"], 1);
    assert_eq!(seed["operation"], "seed");
    assert_eq!(seed["receipt"]["installed_head"], 1);

    let package_spool = source_path.join("replication");
    let install_arguments = [
        "install",
        "--replica-root",
        replica_path.to_str().unwrap(),
        "--package-spool",
        package_spool.to_str().unwrap(),
        "--target-head",
        "2",
        "--generation-growth-reserve-bytes",
        "67108864",
    ];
    let installed = success_json(run(&install_arguments));
    assert_eq!(installed["operation"], "install");
    assert_eq!(installed["receipt"]["previous_head"], 1);
    assert_eq!(installed["receipt"]["installed_head"], 2);
    assert_eq!(installed["receipt"]["packages"], 1);

    let verified = success_json(run(&[
        "verify",
        "--replica-root",
        replica_path.to_str().unwrap(),
    ]));
    assert_eq!(verified["operation"], "verify");
    assert_eq!(verified["receipt"]["verified_head"], 2);

    let replay = success_json(run(&install_arguments));
    assert_eq!(replay["receipt"]["installed_head"], 2);
    assert_eq!(replay["receipt"]["packages"], 0);
    assert_eq!(replay["receipt"]["cloned_files"], 0);
}
