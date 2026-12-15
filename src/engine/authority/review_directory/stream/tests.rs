use super::super::tests::snapshot_row;
use super::*;
use cognivium_common::{Deadline, ResourceBudget};
use cognivium_storage_api::{GovernedIdRangePageBuilder, SnapshotBatchVisitor};
use std::sync::atomic::{AtomicUsize, Ordering};
mod boundaries;
mod malformed;
mod native;

fn accounts(candidates: usize, io: u64) -> (SharedMemoryBudget, SharedResourceBudget) {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(candidates, io, Deadline::after(Duration::from_secs(30))),
        &memory,
    )
    .unwrap();
    (memory, work)
}
fn request<'a>(
    memory: &'a SharedMemoryBudget,
    work: &'a SharedResourceBudget,
) -> ReviewDirectoryRequest<'a> {
    ReviewDirectoryRequest {
        tenant: "tenant-stream",
        status: ObservationStatus::ReviewRequired,
        first_created_at: i64::MIN,
        last_created_at: i64::MAX,
        after: None,
        max_rows: 2,
        max_scanned_ids: 2,
        max_materialized_bytes: 1024 * 1024,
        max_row_payload_bytes: 16 * 1024,
        work,
        memory,
        observer: None,
    }
}
fn locator(tenant: &str, id: &str, state: ObservationStatus, time: i64, seq: u64) -> Mutation {
    let stamp = format::Stamp {
        bindings: bindings(tenant, id).unwrap(),
        status: status(state),
        created_at: time,
        commit_seq: seq,
    };
    let mut payload = vec![0; format::payload_bytes(id.len()).unwrap()];
    format::encode(stamp, id, &mut payload).unwrap();
    Mutation {
        resource_id: ResourceId::parse(
            format::Key::for_entry(stamp.bindings, stamp.status, time).as_str(),
        )
        .unwrap(),
        type_url: format::TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload,
    }
}
fn proof_mutations(seq: u64) -> Vec<Mutation> {
    let digest = [seq as u8; 32];
    vec![
        coverage_v2_mutation(seq, digest).unwrap(),
        coverage_v3_mutation(seq, digest).unwrap(),
        coverage::coverage_mutation(ProjectionSourceDigest::resume(seq, digest)).unwrap(),
    ]
}
fn publish(storage: &LocalStorage, seq: u64, mutations: Vec<Mutation>) {
    let prepared = storage.prepare(&MutationBatch { mutations }).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}
fn config() -> cognivium_storage_local::LocalStorageConfig {
    let mut c = cognivium_storage_local::LocalStorageConfig::default();
    c.columnar.row_group_rows = 2;
    c.columnar.max_cached_row_group_bytes = 1;
    c
}
fn collect(cursor: &mut ReviewDirectoryCursor) -> Vec<(String, i64, u64)> {
    let mut found = Vec::new();
    let mut previous = StorageReadReceipt::default();
    while let Some(page) = cursor.next_page().unwrap() {
        assert!(page.processed_ids() > 0);
        let receipt = page.read();
        assert!(receipt.operation.source_calls >= previous.operation.source_calls);
        assert!(receipt.operation.resident_bytes >= previous.operation.resident_bytes);
        previous = receipt;
        found.extend(
            page.rows()
                .map(|row| (row.id.to_owned(), row.created_at, row.commit_seq)),
        );
    }
    found
}

#[test]
fn real_base_run_delta_filter_four_statuses_closed_times_tenant_and_exclusive_after() {
    let states = [
        ObservationStatus::Committed,
        ObservationStatus::ReviewRequired,
        ObservationStatus::Rejected,
        ObservationStatus::Expired,
    ];
    for mode in ["delta", "run", "base"] {
        let root = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
        let mut mutations = proof_mutations(1);
        for state in states {
            for (i, time) in [i64::MIN, -1, 0, i64::MAX].into_iter().enumerate() {
                for tenant in ["tenant-stream", "foreign"] {
                    mutations.push(locator(tenant, &format!("row-{i}"), state, time, 1));
                }
            }
        }
        publish(&storage, 1, mutations);
        if mode == "run" {
            storage.flush_delta().unwrap();
        }
        if mode == "base" {
            storage.checkpoint(CommitSeq(1)).unwrap();
        }
        let authority = storage.capture_authority(1, 1).unwrap();
        for state in states {
            let (memory, work) = accounts(65536, 1024 * 1024);
            let mut r = request(&memory, &work);
            r.status = state;
            let mut cursor = authority.open_review_directory(&r).unwrap();
            let check = authority
                .open_review_directory(&r)
                .unwrap()
                .next_page()
                .unwrap()
                .unwrap();
            assert!(check.rows().all(|row| row.status == state));
            drop(check);
            assert_eq!(
                collect(&mut cursor)
                    .iter()
                    .map(|r| r.0.as_str())
                    .collect::<Vec<_>>(),
                ["row-0", "row-1", "row-2", "row-3"]
            );
            let after = locator(r.tenant, "row-1", state, -1, 1).resource_id;
            r.after = Some(after.as_str());
            r.first_created_at = -1;
            r.last_created_at = 0;
            assert_eq!(
                collect(&mut authority.open_review_directory(&r).unwrap()),
                [("row-2".into(), 0, 1)]
            );
            drop(cursor);
            drop(work);
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn long_unicode_locator_payload_cap_and_old_current_pin_survive_replacement_checkpoint() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let id = "目录原始ID".repeat(400);
    let original = locator(
        "tenant-stream",
        &id,
        ObservationStatus::ReviewRequired,
        -7,
        1,
    );
    let key = original.resource_id.clone();
    let mut rows = proof_mutations(1);
    rows.push(original);
    publish(&storage, 1, rows);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let pinned = storage.capture_authority(1, 1).unwrap();
    let mut next = proof_mutations(2);
    next.push(Mutation {
        resource_id: key,
        type_url: format::TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Delete,
        payload: vec![],
    });
    next.push(locator(
        "tenant-stream",
        &id,
        ObservationStatus::Committed,
        -7,
        2,
    ));
    publish(&storage, 2, next);
    storage.flush_delta().unwrap();
    storage.checkpoint(CommitSeq(2)).unwrap();
    for cap in [
        format::FIXED_BYTES + id.len(),
        format::FIXED_BYTES + id.len() - 1,
    ] {
        let (memory, work) = accounts(65536, 1024 * 1024);
        let mut r = request(&memory, &work);
        r.max_row_payload_bytes = cap;
        let mut cursor = pinned.open_review_directory(&r).unwrap();
        if cap == format::FIXED_BYTES + id.len() {
            assert_eq!(collect(&mut cursor), [(id.clone(), -7, 1)]);
        } else {
            assert!(cursor.next_page().is_err());
            assert!(matches!(cursor.next_page(), Err(Error::Conflict(_))));
        }
    }
    let (memory, work) = accounts(65536, 1024 * 1024);
    let r = request(&memory, &work);
    let current = storage.capture_authority(2, 2).unwrap();
    let mut cursor = current.open_review_directory(&r).unwrap();
    let first = cursor.next_page().unwrap().unwrap();
    assert_eq!(first.processed_ids(), 1);
    assert_eq!(first.rows().len(), 0);
    assert!(cursor.next_page().unwrap().is_none());
    assert!(matches!(
        storage
            .capture_authority(2, 1)
            .unwrap()
            .open_review_directory(&r),
        Err(Error::InvalidInput(_))
    ));
}

#[derive(Default)]
struct ProofSnapshot {
    rows: Vec<Option<SnapshotRow>>,
    calls: AtomicUsize,
}
impl SnapshotReader for ProofSnapshot {
    fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("must not use unbounded point");
    }
    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        panic!("must not scan");
    }
    fn get_rows_with_payload_limits(
        &self,
        keys: &[ResourceId],
        payload: usize,
        peak: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Vec<Option<SnapshotRow>>> {
        assert_eq!((keys.len(), payload, peak), (3, 88, 4096));
        assert!(options.deadline.is_some());
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.rows.clone())
    }
}
fn proof_snapshot() -> ProofSnapshot {
    ProofSnapshot {
        rows: proof_mutations(1)
            .into_iter()
            .map(|m| Some(snapshot_row(m, 1)))
            .collect(),
        calls: AtomicUsize::new(0),
    }
}
