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
fn v2_backup_seed_package_install_verify_promotion_and_replay_are_process_safe() {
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
    source
        .ingest("tenant", "old-primary-divergent", observation(30))
        .unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: Some(3),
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
        "--generation-format",
        "merkle-v1",
        "--generation-merkle-minimum-payload-bytes",
        "1",
        "--generation-merkle-leaf-bytes",
        "65536",
    ]));
    assert_eq!(seed["schema_version"], 1);
    assert_eq!(seed["operation"], "seed");
    assert_eq!(seed["receipt"]["installed_head"], 1);
    assert_eq!(seed["receipt"]["generation"]["format_version"], 2);
    assert!(
        seed["receipt"]["generation"]["integrity_file_count"]
            .as_u64()
            .unwrap()
            > 0
    );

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
        "--generation-format",
        "merkle-v1",
        "--generation-merkle-minimum-payload-bytes",
        "1",
        "--generation-merkle-leaf-bytes",
        "65536",
    ];
    let installed = success_json(run(&install_arguments));
    assert_eq!(installed["operation"], "install");
    assert_eq!(installed["receipt"]["previous_head"], 1);
    assert_eq!(installed["receipt"]["installed_head"], 2);
    assert_eq!(installed["receipt"]["packages"], 1);
    assert_eq!(installed["receipt"]["generation"]["format_version"], 2);

    let verified = success_json(run(&[
        "verify",
        "--replica-root",
        replica_path.to_str().unwrap(),
        "--generation-format",
        "merkle-v1",
        "--generation-merkle-minimum-payload-bytes",
        "1",
        "--generation-merkle-leaf-bytes",
        "65536",
    ]));
    assert_eq!(verified["operation"], "verify");
    assert_eq!(verified["receipt"]["verified_head"], 2);

    let replay = success_json(run(&install_arguments));
    assert_eq!(replay["receipt"]["installed_head"], 2);
    assert_eq!(replay["receipt"]["packages"], 0);
    assert_eq!(replay["receipt"]["cloned_files"], 0);

    let promoted_seed = temporary.path().join("promoted-seed");
    let promoted_path = temporary.path().join("promoted-primary");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let authorized_at = now.to_string();
    let expires_at = (now + 60_000).to_string();
    let evidence = cognivium_common::Digest::blake3(b"process-old-primary-fence-evidence");
    let promotion = success_json(run(&[
        "promote",
        "--replica-root",
        replica_path.to_str().unwrap(),
        "--seed-backup",
        promoted_seed.to_str().unwrap(),
        "--target-database",
        promoted_path.to_str().unwrap(),
        "--next-lineage",
        "replica-admin-promoted-lineage",
        "--next-source",
        "replica-admin-promoted-source",
        "--authority-id",
        "process-authority",
        "--decision-id",
        "process-decision-0001",
        "--fence-token",
        "7",
        "--authorized-at-millis",
        &authorized_at,
        "--expires-at-millis",
        &expires_at,
        "--evidence-blake3",
        &evidence.value,
        "--confirm-old-primary-fenced",
        "--generation-format",
        "merkle-v1",
        "--generation-merkle-minimum-payload-bytes",
        "1",
        "--generation-merkle-leaf-bytes",
        "65536",
    ]));
    assert_eq!(promotion["operation"], "promote");
    assert_eq!(promotion["receipt"]["promoted_head"], 2);
    assert_eq!(promotion["receipt"]["next_term"], 1);
    assert_eq!(promotion["receipt"]["fence_token"], 7);

    let promoted = Database::open(DatabaseConfig::new(&promoted_path)).unwrap();
    assert_eq!(
        promoted
            .replication_source_status()
            .unwrap()
            .lineage_id
            .as_str(),
        "replica-admin-promoted-lineage"
    );
    promoted
        .ingest("tenant", "after-promotion", observation(3))
        .unwrap();
    promoted
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: Some(3),
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(std::time::Duration::from_secs(60)),
        )
        .unwrap()
        .unwrap();
    assert_eq!(promoted.verify().unwrap().commit_seq, 3);
    drop(promoted);

    let new_replica_path = temporary.path().join("promoted-replica");
    let promoted_replica_seed = success_json(run(&[
        "seed",
        "--replica-root",
        new_replica_path.to_str().unwrap(),
        "--backup",
        promoted_seed.to_str().unwrap(),
        "--lineage",
        "replica-admin-promoted-lineage",
        "--source",
        "replica-admin-promoted-source",
        "--term",
        "1",
    ]));
    assert_eq!(promoted_replica_seed["receipt"]["installed_head"], 2);

    let rejected_old_lineage = run(&[
        "install",
        "--replica-root",
        new_replica_path.to_str().unwrap(),
        "--package-spool",
        package_spool.to_str().unwrap(),
        "--target-head",
        "3",
    ]);
    assert!(!rejected_old_lineage.status.success());
    assert!(
        String::from_utf8_lossy(&rejected_old_lineage.stderr).contains("REPLICA_SOURCE_MISMATCH")
    );

    let new_lineage = success_json(run(&[
        "install",
        "--replica-root",
        new_replica_path.to_str().unwrap(),
        "--package-spool",
        promoted_path.join("replication").to_str().unwrap(),
        "--target-head",
        "3",
    ]));
    assert_eq!(new_lineage["receipt"]["installed_head"], 3);
}
