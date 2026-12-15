use super::*;

#[test]
fn prepared_publication_survives_parent_exhaustion_and_preserves_old_snapshot() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let old = store.snapshot().unwrap();
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    assert_eq!(ticket.expected_previous(), CommitSeq(0));
    assert_eq!(ticket.commit_seq(), CommitSeq(1));
    let expected = ticket.lineage();
    assert_eq!(store.watermark(), CommitSeq(0));
    assert!(store.snapshot().unwrap().is_empty());
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    assert_eq!(ticket.publish().unwrap(), CommitSeq(1));
    assert_eq!(store.lineage().unwrap(), expected);
    assert_eq!(old.watermark(), CommitSeq(0));
    assert!(old.is_empty());
    assert_eq!(store.snapshot().unwrap().len(), 1);
    drop(pressure);
    drop(store);
    drop(old);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn abandoned_publication_refunds_shadow_and_releases_writer_without_publish() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    assert!(memory.usage().used > baseline);
    let error = store
        .apply_prepared(
            prepared(&input(), &memory),
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_DELTA_BUSY");
    assert!(error.retryable);
    drop(ticket);
    assert_eq!(memory.usage().used, baseline);
    assert_eq!(store.watermark(), CommitSeq(0));
    store.apply(&input()).unwrap();
    assert_eq!(store.watermark(), CommitSeq(1));
}

#[test]
fn preparation_refuses_pressure_before_publishing_or_leaking_the_writer() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    let batch = prepared(&input(), &memory);
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    assert_eq!(
        store
            .prepare_publication(batch, Deadline::unbounded())
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(store.watermark(), CommitSeq(0));
    assert!(store.snapshot().unwrap().is_empty());
    drop(pressure);
    assert_eq!(memory.usage().used, baseline);
    store.apply(&input()).unwrap();
}

#[test]
fn prepared_ticket_keeps_only_its_origin_target_alive() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let source = store(&memory);
    let other = store(&memory);
    let ticket = source
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    drop(source);
    ticket.publish().unwrap();
    assert_eq!(other.watermark(), CommitSeq(0));
    assert!(other.snapshot().unwrap().is_empty());
    drop(other);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn publication_after_deadline_expiry_completes_an_already_prepared_update() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let deadline = Deadline::after(Duration::from_millis(100));
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), deadline)
        .unwrap();
    // Deliberately cross the original endpoint without extending it.
    std::thread::sleep(Duration::from_millis(110));
    assert_eq!(deadline.check().unwrap_err().code, "DEADLINE_EXCEEDED");
    ticket.publish().unwrap();
    assert_eq!(store.watermark(), CommitSeq(1));
}

#[test]
fn preparation_rejects_foreign_parent_expiry_busy_writer_and_poison_without_leaks() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let foreign = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    assert_eq!(
        store
            .prepare_publication(prepared(&input(), &foreign), Deadline::unbounded())
            .unwrap_err()
            .code,
        "PAGED_RETENTION_DELTA_CONTRACT"
    );
    assert_eq!(foreign.usage().used, 0);
    assert_eq!(
        store
            .prepare_publication(prepared(&input(), &memory), Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    let held = memory.usage().used;
    let error = store
        .prepare_publication(
            prepared(&input(), &memory),
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_DELTA_BUSY");
    assert!(error.retryable);
    assert_eq!(memory.usage().used, held);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = store.publication.state.write().unwrap();
            panic!("test publication poison");
        }))
        .is_err()
    );
    assert_eq!(ticket.publish().unwrap_err().code, "LOCK_POISONED");
    assert_eq!(
        store
            .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
            .unwrap_err()
            .code,
        "LOCK_POISONED"
    );
    assert_eq!(store.watermark(), CommitSeq(0));
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn insufficient_persistent_node_capacity_releases_every_unpublished_owner() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let measuring = store(&memory);
    let core_bytes = measuring.memory_usage().used;
    drop(measuring);
    let constrained = RetentionDeltaStore::new(
        CommitSeq(0),
        RetentionDeltaConfig {
            maximum_entries: 4,
            maximum_batch_mutations: 2,
            maximum_overlay_bytes: core_bytes,
        },
        &memory,
    )
    .unwrap();
    assert_eq!(
        constrained
            .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(memory.usage().used, core_bytes);
    assert_eq!(constrained.watermark(), CommitSeq(0));
    assert!(constrained.snapshot().unwrap().is_empty());
    drop(constrained);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn prepared_publish_waits_for_reader_and_completes_without_positive_admission() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    let held = store.publication.state.read().unwrap();
    let outcome = std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        scope.spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx.send(ticket.publish()).unwrap();
        });
        let ready = ready_rx.recv_timeout(Duration::from_secs(5));
        let early = result_rx.recv_timeout(Duration::from_millis(100));
        drop(held);
        ready.unwrap();
        assert!(matches!(
            early,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap()
    });
    assert_eq!(outcome.unwrap(), CommitSeq(1));
    drop(pressure);
    assert_eq!(store.snapshot().unwrap().len(), 1);
}

#[test]
fn unbounded_writer_resumes_when_an_abandoned_ticket_releases_its_lease() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let ticket = store
        .prepare_publication(prepared(&input(), &memory), Deadline::unbounded())
        .unwrap();
    let outcome = std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let target = &store;
        scope.spawn(move || {
            ready_tx.send(()).unwrap();
            result_tx.send(target.apply(&input())).unwrap();
        });
        let ready = ready_rx.recv_timeout(Duration::from_secs(5));
        let early = result_rx.recv_timeout(Duration::from_millis(100));
        drop(ticket);
        ready.unwrap();
        assert!(matches!(
            early,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap()
    });
    assert_eq!(outcome.unwrap(), CommitSeq(1));
    assert_eq!(store.snapshot().unwrap().len(), 1);
}

#[test]
fn empty_commit_advances_prepared_lineage_even_when_parent_is_exhausted() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    let baseline = memory.usage().used;
    let batch = RetentionDeltaBatch::empty(CommitSeq(0), CommitSeq(1));
    let ticket = store
        .prepare_publication(prepared(&batch, &memory), Deadline::unbounded())
        .unwrap();
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    ticket.publish().unwrap();
    drop(pressure);
    assert_eq!(store.watermark(), CommitSeq(1));
    assert!(store.snapshot().unwrap().is_empty());
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn prepared_replacement_retains_old_snapshot_nodes_until_their_last_owner() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = store(&memory);
    store.apply(&input()).unwrap();
    let old = store.snapshot().unwrap();
    let mut replacement = input();
    replacement.expected_previous = CommitSeq(1);
    replacement.commit_seq = CommitSeq(2);
    if let RetentionDeltaMutation::Put(RetentionRecord::Claim { value, .. }) =
        &mut replacement.mutations[0]
    {
        value.claim_system_from = 2;
    } else {
        panic!("expected a Claim fixture");
    }
    let ticket = store
        .prepare_publication(prepared(&replacement, &memory), Deadline::unbounded())
        .unwrap();
    let admitted = memory.usage().used;
    ticket.publish().unwrap();
    assert!(memory.usage().used < admitted); // Only ticket charge retires here.
    let pinned = memory.usage().used;
    assert_eq!(old.watermark(), CommitSeq(1));
    assert_eq!(store.watermark(), CommitSeq(2));
    let range = crate::query::RetentionRange::all(RetentionTable::Claim);
    assert!(
        matches!(old.range(&range).next().unwrap().record(), Some(RetentionRecord::Claim { value, .. }) if value.claim_system_from == 1)
    );
    assert!(
        matches!(store.snapshot().unwrap().range(&range).next().unwrap().record(), Some(RetentionRecord::Claim { value, .. }) if value.claim_system_from == 2)
    );
    drop(old);
    assert!(memory.usage().used < pinned);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn preparation_entry_failure_after_one_new_node_preserves_all_published_tables() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let store = RetentionDeltaStore::new(
        CommitSeq(0),
        RetentionDeltaConfig {
            maximum_entries: 2,
            maximum_batch_mutations: 2,
            maximum_overlay_bytes: 1024 * 1024,
        },
        &memory,
    )
    .unwrap();
    store.apply(&input()).unwrap();
    let baseline = memory.usage().used;
    let old = store.snapshot().unwrap();
    let lineage = store.lineage().unwrap();
    let batch = RetentionDeltaBatch {
        expected_previous: CommitSeq(1),
        commit_seq: CommitSeq(2),
        mutations: ["a", "b"]
            .map(|id| {
                RetentionDeltaMutation::Put(RetentionRecord::Claim {
                    key: RetentionKey::Claim {
                        tenant: "tenant".into(),
                        evidence_id: "e".into(),
                        claim_id: id.into(),
                    },
                    value: ClaimValue {
                        claim_system_from: 2,
                        eligible_for_expiry: true,
                    },
                })
            })
            .to_vec(),
    };
    assert_eq!(
        store
            .prepare_publication(prepared(&batch, &memory), Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_DELTA_LIMIT"
    );
    assert_eq!(store.lineage().unwrap(), lineage);
    assert_eq!(store.snapshot().unwrap().len(), old.len());
    assert_eq!(memory.usage().used, baseline);
    // The failed preparation also relinquished its exclusive writer lease.
    let empty = RetentionDeltaBatch::empty(CommitSeq(1), CommitSeq(2));
    store
        .prepare_publication(
            prepared(&empty, &memory),
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap()
        .publish()
        .unwrap();
}
