//! Actual original-account pressure, strict binding and live-reader refusal.
use super::*;
use crate::{EncryptedPrepare, EncryptedPreparePressure};
mod coalescing;
mod coalescing_protocol;
mod limits;

fn batch(value: u8, bytes: usize) -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(format!("pressure-{value}")).unwrap(),
            type_url: "pressure.original".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![value; bytes],
        }],
    }
}

fn publish(storage: &LocalStorage, write: Box<dyn cognivium_storage_api::PreparedWrite>, seq: u64) {
    storage
        .publish_encrypted_commit_deferred(
            write,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

struct Fixture {
    storage: Arc<LocalStorage>,
    provider: Arc<PausedProvider>,
    _root: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig::default();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::storage(
        root.path(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    publish(&storage, storage.prepare(&batch(1, 64 * 1024)).unwrap(), 1);
    assert_eq!(
        storage
            .encrypted_operational_snapshot()
            .unwrap()
            .freezes_total,
        0
    );
    Fixture {
        storage,
        provider,
        _root: root,
    }
}

fn held(f: &Fixture) -> cognivium_common::MemoryReservation {
    let usage = f.storage.delta_budget.usage();
    f.storage
        .delta_budget
        .reserve(usage.limit - usage.used - 1)
        .unwrap()
}

fn capture(
    f: &Fixture,
    batch: &MutationBatch,
    deadline: Option<cognivium_common::Deadline>,
) -> Box<EncryptedPreparePressure> {
    match f.storage.prepare_encrypted_commit(batch, deadline).unwrap() {
        EncryptedPrepare::Pressure(ticket) => ticket,
        EncryptedPrepare::Admitted(_) => {
            panic!("original Delta account must reject actual candidate")
        }
    }
}

#[test]
fn real_pressure_continuation_forces_original_prefix_and_admits_under_the_held_account() {
    let f = fixture();
    let pressure = held(&f);
    let input = batch(2, 8);
    let calls = f.provider.calls.load(Ordering::SeqCst);
    let ticket = capture(&f, &input, None);
    assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls);
    let before = f.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        before.memtable_retained_bytes,
        before.memtable_retained_limit_bytes - 1
    );
    assert!(!before.prepared_write_pending);
    let write = f
        .storage
        .resume_encrypted_prepare(*ticket, &input, None)
        .unwrap();
    assert_eq!(write.commit_seq(), CommitSeq(2));
    let prepared = f.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            prepared.logical_head,
            prepared.durable_delta_watermark,
            prepared.freezes_total
        ),
        (CommitSeq(1), CommitSeq(1), 1)
    );
    assert!(prepared.prepared_write_pending && !prepared.publication.recovery_required);
    assert!(prepared.memtable_retained_bytes < before.memtable_retained_bytes);
    publish(&f.storage, write, 2);
    assert_eq!(
        f.storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch(1, 1).mutations[0].resource_id)
            .unwrap(),
        Some(vec![1; 64 * 1024])
    );
    assert_eq!(
        f.storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&input.mutations[0].resource_id)
            .unwrap(),
        Some(vec![2; 8])
    );
    drop(pressure);
}

#[test]
fn cancellation_and_wrong_batch_refund_original_ticket_fees_without_provider_work() {
    let f = fixture();
    let pressure = held(&f);
    let input = batch(2, 8);
    let account = f.storage.delta_budget.usage().used;
    let metadata = f.storage.metadata_memory.usage().used;
    let calls = f.provider.calls.load(Ordering::SeqCst);
    let ticket = capture(&f, &input, None);
    assert!(f.storage.metadata_memory.usage().used > metadata);
    drop(ticket);
    assert_eq!(f.storage.metadata_memory.usage().used, metadata);
    for field in 0..7 {
        let ticket = capture(&f, &input, None);
        let mut wrong = input.clone();
        match field {
            0 => wrong.mutations[0].payload[0] ^= 1,
            1 => wrong.mutations[0].payload.push(0),
            2 => wrong.mutations[0].type_url.push('x'),
            3 => wrong.mutations[0].schema_version += 1,
            4 => wrong.mutations[0].operation = MutationOperation::Delete,
            5 => wrong.mutations[0].resource_id = ResourceId::parse("foreign-row").unwrap(),
            6 => wrong.mutations.clear(),
            _ => unreachable!(),
        }
        assert_eq!(
            f.storage
                .resume_encrypted_prepare(*ticket, &wrong, None)
                .unwrap_err()
                .code,
            "INVALID_PREPARED_WRITE"
        );
        assert_eq!(f.storage.metadata_memory.usage().used, metadata);
        assert_eq!(f.storage.delta_budget.usage().used, account);
        assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls);
        assert!(
            !f.storage
                .encrypted_operational_snapshot()
                .unwrap()
                .prepared_write_pending
        );
    }
    drop(pressure);
}

#[test]
fn pinned_old_delta_reader_refuses_retry_without_a_replacement_pool_or_early_refund() {
    let f = fixture();
    let old = f.storage.snapshot(CommitSeq(1)).unwrap();
    let pressure = held(&f);
    let account = f.storage.delta_budget.usage().used;
    let input = batch(2, 8);
    let ticket = capture(&f, &input, None);
    assert_eq!(
        f.storage
            .resume_encrypted_prepare(*ticket, &input, None)
            .unwrap_err()
            .code,
        "STORAGE_BACKPRESSURE"
    );
    assert_eq!(f.storage.delta_budget.usage().used, account);
    assert_eq!(
        old.get(&batch(1, 1).mutations[0].resource_id).unwrap(),
        Some(vec![1; 64 * 1024])
    );
    assert!(
        !f.storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    drop(old);
    let EncryptedPrepare::Admitted(write) =
        f.storage.prepare_encrypted_commit(&input, None).unwrap()
    else {
        panic!("released original reader must restore original Delta account capacity")
    };
    publish(&f.storage, write, 2);
    drop(pressure);
}

#[test]
fn foreign_instance_refuses_original_ticket_before_any_provider_or_publication_work() {
    let first = fixture();
    let other = fixture();
    let pressure = held(&first);
    let input = batch(2, 8);
    let ticket = capture(&first, &input, None);
    let calls = other.provider.calls.load(Ordering::SeqCst);
    let before = other.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        other
            .storage
            .resume_encrypted_prepare(*ticket, &input, None)
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    let after = other.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            before.logical_head,
            before.durable_delta_watermark,
            before.freezes_total
        ),
        (
            after.logical_head,
            after.durable_delta_watermark,
            after.freezes_total
        )
    );
    assert_eq!(other.provider.calls.load(Ordering::SeqCst), calls);
    assert!(!after.prepared_write_pending);
    drop(pressure);
}

#[test]
fn logical_or_physical_parent_advance_refuses_pressure_ticket_before_a_second_freeze() {
    for logical in [false, true] {
        let f = fixture();
        let pressure = held(&f);
        let input = batch(2, 8);
        let ticket = capture(&f, &input, None);
        drop(pressure);
        if logical {
            publish(&f.storage, f.storage.prepare(&batch(3, 8)).unwrap(), 2);
        } else {
            f.storage.flush_delta().unwrap();
        }
        let calls = f.provider.calls.load(Ordering::SeqCst);
        let before = f.storage.encrypted_operational_snapshot().unwrap();
        assert_eq!(
            f.storage
                .resume_encrypted_prepare(*ticket, &input, None)
                .unwrap_err()
                .code,
            "STORAGE_PREPARED_STALE"
        );
        let after = f.storage.encrypted_operational_snapshot().unwrap();
        assert_eq!(
            (
                before.logical_head,
                before.durable_delta_watermark,
                before.freezes_total
            ),
            (
                after.logical_head,
                after.durable_delta_watermark,
                after.freezes_total
            )
        );
        assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls);
        assert!(!after.prepared_write_pending && !after.publication.recovery_required);
    }
}

#[test]
fn none_or_later_deadline_cannot_renew_the_original_pressure_endpoint() {
    for later in [None, Some(cognivium_common::Deadline::unbounded())] {
        let f = fixture();
        let pressure = held(&f);
        let input = batch(2, 8);
        let deadline = cognivium_common::Deadline::after(Duration::from_millis(100));
        let ticket = capture(&f, &input, Some(deadline));
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
        let calls = f.provider.calls.load(Ordering::SeqCst);
        assert_eq!(
            f.storage
                .resume_encrypted_prepare(*ticket, &input, later)
                .unwrap_err()
                .code,
            "IO_ADMISSION_TIMEOUT"
        );
        assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls);
        let status = f.storage.encrypted_operational_snapshot().unwrap();
        assert_eq!(
            (
                status.logical_head,
                status.durable_delta_watermark,
                status.freezes_total
            ),
            (CommitSeq(1), CommitSeq(0), 0)
        );
        assert!(!status.prepared_write_pending && !status.publication.recovery_required);
        drop(pressure);
    }
}

#[test]
fn original_pressure_deadline_expiring_in_real_delta_provider_never_selects_control() {
    let f = fixture();
    let pressure = held(&f);
    let input = batch(2, 8);
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
    let ticket = capture(&f, &input, Some(deadline));
    let calls = f.provider.calls.load(Ordering::SeqCst);
    f.provider.armed.store(true, Ordering::SeqCst);
    let working = f.storage.clone();
    let worker =
        std::thread::spawn(move || working.resume_encrypted_prepare(*ticket, &input, None));
    let (pause, _) = f
        .provider
        .changed
        .wait_timeout_while(
            f.provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |p| !p.entered,
        )
        .unwrap();
    let entered = pause.entered;
    let before_expiry = deadline.check().is_ok();
    drop(pause);
    if entered {
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
    }
    f.provider.release();
    let result = worker.join().unwrap();
    assert!(
        entered && before_expiry,
        "actual pressure Delta pause not reached before expiry: {result:?}"
    );
    assert_eq!(result.unwrap_err().code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls + 1);
    let status = f.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            status.logical_head,
            status.durable_delta_watermark,
            status.freezes_total
        ),
        (CommitSeq(1), CommitSeq(0), 0)
    );
    assert!(!status.prepared_write_pending);
    drop(pressure);
}

#[test]
fn original_pressure_deadline_expiring_in_control_key_stops_before_the_next_provider() {
    let f = fixture();
    let pressure = held(&f);
    let input = batch(2, 8);
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
    let ticket = capture(&f, &input, Some(deadline));
    let calls = f.provider.calls.load(Ordering::SeqCst);
    f.provider
        .pause_kind
        .store(ObjectKind::Control as usize, Ordering::SeqCst);
    f.provider.armed.store(true, Ordering::SeqCst);
    let working = f.storage.clone();
    let worker =
        std::thread::spawn(move || working.resume_encrypted_prepare(*ticket, &input, None));
    let (pause, _) = f
        .provider
        .changed
        .wait_timeout_while(
            f.provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |p| !p.entered,
        )
        .unwrap();
    let entered = pause.entered;
    let before_expiry = deadline.check().is_ok();
    drop(pause);
    if entered {
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
    }
    f.provider.release();
    let result = worker.join().unwrap();
    assert!(
        entered && before_expiry,
        "actual Control key not reached before expiry: {result:?}"
    );
    assert_eq!(result.unwrap_err().code, "DEADLINE_EXCEEDED");
    // Original Delta generate/decrypt and first Control generate only.
    assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls + 3);
    let status = f.storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            status.logical_head,
            status.durable_delta_watermark,
            status.freezes_total
        ),
        (CommitSeq(1), CommitSeq(0), 0)
    );
    assert!(!status.prepared_write_pending && status.publication.recovery_required);
    drop(pressure);
}
