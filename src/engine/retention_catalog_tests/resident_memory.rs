use super::*;

#[test]
fn actual_register_retains_config_fee_on_original_parent() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let before = catalog.memory_usage().used;
    let mut generation = building(1, 1);
    generation.provider_config = vec![b' '; 64 * 1024];
    generation.descriptor.config_digest = Digest::blake3(&generation.provider_config);
    let owned_bytes = generation.provider_config.capacity();
    commit(
        &db,
        "register-resident",
        IntegrationOperation::RegisterRetentionGeneration { generation },
    );
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 2);
    assert!(
        catalog.memory_usage().used >= before + owned_bytes,
        "a real durable register must retain its config fee, not just metadata"
    );
    let parent = db.resource_governor.retained_memory().clone();
    drop(db);
    assert!(parent.usage().used >= catalog.memory_usage().used);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}
