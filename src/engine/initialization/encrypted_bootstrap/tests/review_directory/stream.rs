use super::*;
use crate::engine::authority::{AuthorityRepository, ReviewDirectoryRequest};
use crate::engine::test_tempdir as tempfile;
use cognivium_common::{Deadline, ResourceBudget, SharedResourceBudget};

#[test]
fn authenticated_encrypted_owned_cursor_and_readonly_reopen_preserve_current_directory() {
    let (_source, _, records) = source();
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &records,
        records.len() as u64,
        0,
        |_, batch| strip(batch),
    );
    let opened = open(&config, provider.clone()).unwrap();
    let storage = &opened.storage;
    let head = records.len() as u64;
    let authority = storage.capture_authority(head, head).unwrap();
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(
            65536,
            8 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        &memory,
    )
    .unwrap();
    let request = ReviewDirectoryRequest {
        tenant: "tenant-b",
        status: crate::model::ObservationStatus::ReviewRequired,
        first_created_at: i64::MIN,
        last_created_at: i64::MAX,
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 1024 * 1024,
        max_row_payload_bytes: 16384,
        work: &work,
        memory: &memory,
        observer: None,
    };
    let mut cursor = authority.open_review_directory(&request).unwrap();
    let first = cursor.next_page().unwrap().unwrap();
    assert_eq!(first.rows().len(), 1);
    let id = first.rows().next().unwrap().id.to_owned();
    assert!(cursor.next_page().unwrap().is_none());
    drop(cursor);
    drop(authority);
    drop(opened);
    assert_eq!(first.rows().next().unwrap().id, id);
    // A new authenticated read-only owner must independently validate v4.
    let before = bytes(directory.path());
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay = MemoryConsolidationMemory::new_replay(catalog.clone());
    let readonly = EncryptedBootstrap::open_installed_read_only(
        &config,
        &resources(governor(), provider, DATABASE_ID),
        &replay_resources(&config, &catalog, &replay),
        head,
    )
    .unwrap();
    let authority = readonly.storage.capture_authority(head, head).unwrap();
    let mut cursor = authority.open_review_directory(&request).unwrap();
    assert_eq!(
        cursor
            .next_page()
            .unwrap()
            .unwrap()
            .rows()
            .next()
            .unwrap()
            .id,
        id
    );
    assert!(cursor.next_page().unwrap().is_none());
    drop(cursor);
    drop(authority);
    drop(readonly);
    assert_eq!(bytes(directory.path()), before);
    drop(first);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}
