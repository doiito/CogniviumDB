use super::*;

#[test]
fn missing_and_corrupt_proofs_are_not_empty_directories_and_old_storage_is_unsupported() {
    for index in 0..3 {
        let source = proof_snapshot();
        let (memory, work) = accounts(100, 10000);
        let mut absent = source.rows.clone();
        absent[index] = None;
        let absent = ProofSnapshot {
            rows: absent,
            calls: AtomicUsize::new(0),
        };
        assert!(
            matches!(proof::verify(&absent,1,&request(&memory,&work)),Err(Error::RecoveryRequired{code,..}) if code=="OBSERVATION_REVIEW_DIRECTORY_UNAVAILABLE")
        );
        let mut corrupt = source.rows.clone();
        corrupt[index].as_mut().unwrap().payload[0] ^= 1;
        let corrupt = ProofSnapshot {
            rows: corrupt,
            calls: AtomicUsize::new(0),
        };
        assert!(matches!(
            proof::verify(&corrupt, 1, &request(&memory, &work)),
            Err(Error::Corruption { .. })
        ));
    }
    let mut source = proof_snapshot();
    let changed = coverage_v3_mutation(1, [55; 32]).unwrap();
    source.rows[1] = Some(snapshot_row(changed, 1));
    let (memory, work) = accounts(100, 10000);
    assert!(matches!(
        proof::verify(&source, 1, &request(&memory, &work)),
        Err(Error::Corruption { .. })
    ));
    struct Legacy;
    impl SnapshotReader for Legacy {
        fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
            panic!("must not fall back to ordinary get");
        }
        fn scan_type_batches(
            &self,
            _: &str,
            _: usize,
            _: &mut SnapshotBatchVisitor<'_>,
        ) -> cognivium_common::Result<()> {
            panic!("must not scan");
        }
    }
    assert!(
        matches!(open(&Legacy,1,1,&request(&memory,&work)),Err(Error::Conflict(message)) if message.contains("UNSUPPORTED_STORAGE_OPERATION"))
    );
}

#[test]
fn real_proof_batch_rejects_huge_envelope_before_owned_materialization() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let mut mutations = proof_mutations(1);
    // Legal for Storage (4096-byte type ceiling), larger than the proof's
    // 4096-byte complete point-batch materialization peak after both copies.
    mutations[2].type_url = "m".repeat(2048);
    publish(&storage, 1, mutations);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let (memory, work) = accounts(1000, 10000);
    let before = storage.maintenance_snapshot().unwrap();
    assert!(proof::verify(snapshot.as_ref(), 1, &request(&memory, &work)).is_err());
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        after.lazy_payload_materializations,
        before.lazy_payload_materializations
    );
    assert_eq!(
        after.lazy_payload_read_bytes,
        before.lazy_payload_read_bytes
    );
}

#[test]
fn bad_later_locator_never_publishes_a_partial_page_and_keeps_no_owned_rows() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let mut rows = vec![
        locator(
            "tenant-stream",
            "first",
            ObservationStatus::ReviewRequired,
            0,
            1,
        ),
        locator(
            "tenant-stream",
            "second",
            ObservationStatus::ReviewRequired,
            1,
            1,
        ),
    ];
    rows[1].payload[format::HEADER_BYTES] ^= 1;
    rows.extend(proof_mutations(1));
    publish(&storage, 1, rows);
    let (memory, work) = accounts(1000, 10000);
    let mut cursor = storage
        .capture_authority(1, 1)
        .unwrap()
        .open_review_directory(&request(&memory, &work))
        .unwrap();
    assert!(matches!(cursor.next_page(), Err(Error::Corruption { .. })));
    assert!(matches!(cursor.next_page(), Err(Error::Conflict(_))));
    drop(cursor);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

fn owned_page(scope: &Scope, time: i64) -> GovernedIdRangePage {
    let mutation = locator(
        &scope.tenant,
        "one",
        ObservationStatus::ReviewRequired,
        time,
        1,
    );
    let row = snapshot_row(mutation, 1);
    let bytes = row.resource_id.as_str().len() + row.type_url.len() + row.payload.len();
    let row = Retained::new(&scope.memory, bytes, || row).unwrap();
    let mut page = GovernedIdRangePageBuilder::new(&scope.memory, 1).unwrap();
    page.push(row).unwrap();
    page.finish(1, StorageReadReceipt::default()).unwrap()
}
struct PanicCursor {
    first: Option<GovernedIdRangePage>,
}
impl std::fmt::Debug for PanicCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PanicCursor")
    }
}
impl GovernedIdRangeCursor for PanicCursor {
    fn next_page(&mut self) -> cognivium_common::Result<Option<GovernedIdRangePage>> {
        if let Some(first) = self.first.take() {
            return Ok(Some(first));
        }
        panic!("injected provider unwind")
    }
}

#[test]
fn provider_unwind_fences_cursor_and_returned_page_retains_its_original_owner() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    publish(&storage, 1, proof_mutations(1));
    let (memory, work) = accounts(1000, 10000);
    let mut cursor = storage
        .capture_authority(1, 1)
        .unwrap()
        .open_review_directory(&request(&memory, &work))
        .unwrap();
    let scope = cursor.state.as_ref().unwrap().scope.clone();
    cursor.state.as_mut().unwrap().source = Box::new(PanicCursor {
        first: Some(owned_page(&scope, 0)),
    });
    drop(scope);
    let first = cursor.next_page().unwrap().unwrap();
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cursor.next_page())).is_err());
    assert!(matches!(cursor.next_page(), Err(Error::Conflict(_))));
    assert_eq!(first.rows().next().unwrap().id, "one");
    assert!(!format!("{first:?} {cursor:?}").contains("tenant-stream"));
    drop(cursor);
    drop(work);
    assert!(memory.usage().used > 0);
    drop(first);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn cross_page_duplicate_and_out_of_range_provider_rows_fail_closed_after_valid_page() {
    for time in [0, -1] {
        let (memory, work) = accounts(100, 10000);
        let scope = Arc::new(
            Retained::new(&memory, 13, || Scope {
                tenant: "tenant-stream".into(),
                tenant_digest: tenant_digest("tenant-stream"),
                range: format::range::KeyRange::new(
                    tenant_digest("tenant-stream"),
                    format::Status::ReviewRequired,
                    0,
                    1,
                )
                .unwrap(),
                head: 1,
                max_rows: 1,
                max_ids: 1,
                max_bytes: 1024 * 1024,
                max_payload: 1024,
                work: work.clone(),
                memory: memory.clone(),
            })
            .unwrap(),
        );
        let mut previous = None;
        let page = page::validate(
            owned_page(&scope, 0),
            scope.clone(),
            &mut previous,
            memory.reserve(page::frame_bytes(1).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(
            page::validate(
                owned_page(&scope, time),
                scope.clone(),
                &mut previous,
                memory.reserve(page::frame_bytes(1).unwrap()).unwrap()
            )
            .is_err()
        );
        assert_eq!(page.rows().next().unwrap().id, "one");
        drop(page);
        drop(scope);
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }
}
