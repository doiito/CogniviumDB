use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;

use crate::engine::Database;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::persistence::load_checkpoint_records;
use crate::model::{ExecutionReceiptWriteRequest, ProvenanceWriteRequest};

use super::*;

#[test]
fn encrypted_execution_wal_uncertainty_replays_with_retained_catalog_owners() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let provenance = database
        .register_provenance(
            "tenant-execution-fault",
            "provenance-seed",
            &ProvenanceWriteRequest {
                id: Some("fault-provenance".into()),
                kind: "tool".into(),
                external_id: "fault-runner".into(),
                version: "1".into(),
                digest: "sha256:12345678".into(),
                uri: Some("urn:encrypted-provenance-fault-marker".into()),
                producer_system: "runtime-fault".into(),
            },
        )
        .unwrap();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);
    drop(database);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);

    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = super::memory_ttl::open_runtime(
        &config,
        governor.clone(),
        provider.clone(),
        transaction_memory.clone(),
    );
    let query_memory = SharedMemoryBudget::new(1024 * 1024);
    let stored = runtime
        .provenance_ref("tenant-execution-fault", &provenance.id, &query_memory)
        .unwrap();
    assert_eq!(stored.external_id, "fault-runner");
    assert!(query_memory.usage().used > 0);
    drop(stored);
    assert_eq!(query_memory.usage().used, 0);

    let request = ExecutionReceiptWriteRequest {
        id: Some("fault-receipt".into()),
        invocation_id: "fault-invocation".into(),
        producer_system: "runtime-fault".into(),
        started_at: 10,
        finished_at: 20,
        input_digest: "sha256:11111111".into(),
        output_digest: "sha256:22222222".into(),
        external_provenance_ids: vec![provenance.id.clone()],
        knowledge_snapshot: Some(1),
        status: "succeeded".into(),
        signature: Some("signed-fault-receipt".into()),
    };
    let error = runtime
        .record_execution_with_fault(
            "tenant-execution-fault",
            "execution-fault-commit",
            &request,
            CommitFault::AfterWalAppend,
        )
        .unwrap_err();
    assert!(matches!(error, Error::RecoveryRequired { .. }));
    assert_eq!(runtime.heads().unwrap(), (2, 1, 1));
    assert_eq!(transaction_memory.usage().used, 0);
    assert!(
        runtime
            .register_provenance(
                "tenant-execution-fault",
                "fenced-provenance",
                &ProvenanceWriteRequest {
                    id: None,
                    kind: "model".into(),
                    external_id: "blocked".into(),
                    version: "1".into(),
                    digest: "sha256:33333333".into(),
                    uri: None,
                    producer_system: "runtime-fault".into(),
                },
            )
            .is_err()
    );
    drop(runtime);

    let reopened_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let reopened =
        super::memory_ttl::open_runtime(&config, governor, provider, reopened_memory.clone());
    assert_eq!(reopened.heads().unwrap(), (2, 2, 2));
    let replay = reopened
        .record_execution("tenant-execution-fault", "execution-fault-commit", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 2);
    let receipt = reopened
        .execution_receipt("tenant-execution-fault", &replay.id, &query_memory)
        .unwrap();
    assert_eq!(receipt.external_provenance_ids, vec![provenance.id]);
    drop(receipt);
    assert_eq!(query_memory.usage().used, 0);
    let mut drifted = request;
    drifted.status = "failed".into();
    assert!(matches!(
        reopened.record_execution("tenant-execution-fault", "execution-fault-commit", &drifted,),
        Err(Error::Conflict(_))
    ));
    assert_eq!(reopened_memory.usage().used, 0);
}
