//! Coherent pair of MVCC views without unbounded read-lock waiting.
use super::*;

pub struct SnapshotPair {
    pub earlier: Box<dyn SnapshotReader>,
    /// None when both requested sequences are equal.
    pub later: Option<Box<dyn SnapshotReader>>,
}

impl std::fmt::Debug for SnapshotPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotPair")
            .field("has_later_snapshot", &self.later.is_some())
            .finish_non_exhaustive()
    }
}

impl LocalStorage {
    /// One actual durable head and its pinned snapshot, with bounded admission.
    pub fn head_snapshot_before(
        &self,
        deadline: Deadline,
    ) -> Result<(CommitSeq, Box<dyn SnapshotReader>)> {
        let state = self.read_state_before(deadline)?;
        let head = state.head;
        let snapshot = self.snapshot_from_state(&state, head)?;
        deadline.check()?;
        Ok((head, snapshot))
    }

    pub fn snapshot_pair_before(
        &self,
        earlier: CommitSeq,
        later: CommitSeq,
        deadline: Deadline,
    ) -> Result<SnapshotPair> {
        if earlier > later {
            return Err(StableError::new(
                "INVALID_SNAPSHOT_RANGE",
                "earlier snapshot exceeds later snapshot",
            ));
        }
        let state = self.read_state_before(deadline)?;
        let current = (later != earlier)
            .then(|| self.snapshot_from_state(&state, later))
            .transpose()?;
        let earlier = self.snapshot_from_state(&state, earlier)?;
        deadline.check()?;
        Ok(SnapshotPair {
            earlier,
            later: current,
        })
    }

    fn read_state_before(
        &self,
        deadline: Deadline,
    ) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        loop {
            deadline.check()?;
            match self.state.try_read() {
                Ok(guard) => return Ok(guard),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(StableError::new(
                        "LOCK_POISONED",
                        "storage read lock poisoned",
                    ));
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    std::thread::sleep(std::time::Duration::from_millis(1))
                }
            }
        }
    }

    pub(crate) fn snapshot_from_state(
        &self,
        state: &State,
        seq: CommitSeq,
    ) -> Result<Box<dyn SnapshotReader>> {
        if seq > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "snapshot is newer than storage head",
            ));
        }
        Ok(Box::new(LocalSnapshot {
            seq,
            files: state.file_view.clone(),
            delta: state.delta.snapshot(),
            point: self.point.clone(),
            max_point_batch_rows: self.config.max_point_batch_rows,
            max_point_batch_materialized_bytes: self.config.max_point_batch_materialized_bytes,
            max_range_page_rows: self.config.max_range_page_rows,
            max_range_page_materialized_bytes: self.config.max_range_page_materialized_bytes,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_storage_api::{Mutation, MutationOperation};
    use cognivium_types::ResourceId;
    fn deadline() -> Deadline {
        Deadline::after(std::time::Duration::from_millis(1000))
    }
    fn put(store: &LocalStorage, seq: u64, body: &str) {
        let batch = MutationBatch {
            mutations: vec![Mutation {
                resource_id: ResourceId::parse("test:row").unwrap(),
                type_url: "test.row".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: body.as_bytes().to_vec(),
            }],
        };
        let prepared = store.prepare(&batch).unwrap();
        store
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .unwrap();
    }
    #[test]
    fn current_head_snapshot_has_bounded_admission_and_pins_the_captured_head() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalStorage::open(root.path()).unwrap();
        let guard = store.state.write().unwrap();
        assert!(
            matches!(store.head_snapshot_before(Deadline::after(std::time::Duration::from_millis(1))),
            Err(error) if error.code == "DEADLINE_EXCEEDED")
        );
        drop(guard);
        put(&store, 1, "original");
        let (head, snapshot) = store.head_snapshot_before(deadline()).unwrap();
        assert_eq!(head, CommitSeq(1));
        put(&store, 2, "later");
        let key = ResourceId::parse("test:row").unwrap();
        assert_eq!(
            snapshot.get_row(&key).unwrap().unwrap().payload,
            b"original"
        );
        assert_eq!(
            store.head_snapshot_before(deadline()).unwrap().0,
            CommitSeq(2)
        );
    }

    #[test]
    fn pair_lock_wait_times_out_and_recovers() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalStorage::open(root.path()).unwrap();
        let guard = store.state.write().unwrap();
        let result = store.snapshot_pair_before(
            CommitSeq(0),
            CommitSeq(0),
            Deadline::after(std::time::Duration::from_millis(1)),
        );
        assert!(matches!(result,Err(error) if error.code=="DEADLINE_EXCEEDED"));
        drop(guard);
        assert!(
            store
                .snapshot_pair_before(CommitSeq(0), CommitSeq(0), deadline())
                .unwrap()
                .later
                .is_none()
        );
        store.snapshot(CommitSeq(0)).unwrap();
    }
    #[test]
    fn pair_keeps_both_versions_through_later_writes_and_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalStorage::open(root.path()).unwrap();
        put(&store, 1, "old");
        put(&store, 2, "new");
        let pair = store
            .snapshot_pair_before(CommitSeq(1), CommitSeq(2), deadline())
            .unwrap();
        put(&store, 3, "latest");
        store.checkpoint(CommitSeq(3)).unwrap();
        let key = ResourceId::parse("test:row").unwrap();
        assert_eq!(pair.earlier.get_row(&key).unwrap().unwrap().payload, b"old");
        assert_eq!(
            pair.later
                .as_ref()
                .unwrap()
                .get_row(&key)
                .unwrap()
                .unwrap()
                .payload,
            b"new"
        );
        assert_eq!(
            store
                .snapshot(CommitSeq(3))
                .unwrap()
                .get_row(&key)
                .unwrap()
                .unwrap()
                .payload,
            b"latest"
        );
    }
    #[test]
    fn pair_rejects_expired_future_and_reversed_requests() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalStorage::open(root.path()).unwrap();
        assert!(
            store
                .snapshot_pair_before(CommitSeq(1), CommitSeq(0), deadline())
                .is_err()
        );
        assert!(
            store
                .snapshot_pair_before(CommitSeq(0), CommitSeq(1), deadline())
                .is_err()
        );
        assert!(
            store
                .snapshot_pair_before(
                    CommitSeq(0),
                    CommitSeq(0),
                    Deadline::after(std::time::Duration::ZERO)
                )
                .is_err()
        );
    }
}
