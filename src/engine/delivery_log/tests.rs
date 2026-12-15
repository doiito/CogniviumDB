use super::*;
use std::cell::Cell;

struct Sample<'a>(u64, &'a Cell<usize>);

impl Sequenced for Sample<'_> {
    fn sequence(&self) -> u64 {
        self.1.set(self.1.get() + 1);
        self.0
    }
}

#[test]
fn deep_cursor_work_is_logarithmic_and_storage_constant() {
    let calls = Cell::new(0);
    let mut log = DeliveryLog::default();
    for seq in 1..=32_768 {
        log.push(Sample(seq, &calls));
        log.push(Sample(seq, &calls));
    }
    let writes = calls.replace(0);
    assert_eq!(writes, 2 * (log.len() - 1));
    let extra = size_of::<DeliveryLog<OutboxEvent>>() - size_of::<Vec<OutboxEvent>>();
    assert!(extra <= size_of::<usize>());
    for cursor in [0, 1, 16_384, 32_766, 32_768, u64::MAX] {
        calls.set(0);
        let expected = log
            .iter()
            .filter(|e| e.sequence() > cursor)
            .map(|e| e.0)
            .collect::<Vec<_>>();
        let linear = calls.replace(0);
        let suffix = log.candidate_suffix(cursor);
        let seek = calls.replace(0);
        let actual = suffix
            .iter()
            .filter(|e| e.sequence() > cursor)
            .map(|e| e.0)
            .collect::<Vec<_>>();
        let retained = calls.get();
        assert_eq!(linear, log.len());
        assert_eq!(actual, expected);
        assert_eq!(suffix.len(), expected.len());
        assert!(seek <= 20);
        println!(
            "after={cursor} linear={linear} seek={seek} remaining={retained} append_comparisons={} extra_inline_bytes={extra}",
            writes / 2
        );
    }
}

#[test]
fn every_replayed_prefix_preserves_the_original_filter_on_disorder() {
    let calls = Cell::new(0);
    let mut log = DeliveryLog::<Sample<'_>>::default();
    assert!(log.candidate_suffix(0).is_empty());
    for seq in [0, 1, 1, 2, 6, 6, 9, 4, 7, 11, u64::MAX] {
        log.push(Sample(seq, &calls));
        for after in (0..=12).chain([u64::MAX - 1, u64::MAX]) {
            let keep = |items: &[Sample<'_>]| {
                items
                    .iter()
                    .filter(|v| v.0 > after)
                    .map(|v| v.0)
                    .collect::<Vec<_>>()
            };
            assert_eq!(keep(log.candidate_suffix(after)), keep(&log));
        }
    }
    assert_eq!(log.candidate_suffix(8).len(), log.len());
}

fn event(tenant: &str, seq: u64) -> OutboxEvent {
    OutboxEvent {
        id: seq.to_string(),
        tenant_id: tenant.into(),
        event_type: "resource.changed".into(),
        aggregate_id: "id".into(),
        commit_seq: seq,
        created_at: 0,
        hook: None,
    }
}

#[test]
fn boundary_groups_and_errors_survive_seeks_and_interleaved_tenants() {
    use super::super::outbox_page::page;
    let mut log = DeliveryLog::default();
    for seq in 1..=10_002 {
        log.push(event("other", seq));
        log.push(event("mine", seq));
    }
    log.push(event("mine", 10_002));
    let all = page(&log, "mine", 2, usize::MAX).unwrap();
    assert_eq!(all.len(), 10_001);
    assert_eq!(all[0].commit_seq, 3);
    assert_eq!(all[10_000].commit_seq, 10_002);
    assert_eq!(page(&log, "other", 2, usize::MAX).unwrap().len(), 10_000);
    assert_eq!(page(&log, "mine", 10_001, 1).unwrap().len(), 2);
    for (tenant, cursor, limit) in [
        ("missing", 0, 2),
        ("mine", u64::MAX, 2),
        ("mine", 10_001, 0),
    ] {
        assert!(page(&log, tenant, cursor, limit).unwrap().is_empty());
    }
    log.push(event("mine", 10_002));
    assert!(page(&log, "mine", 10_001, 1).is_err());
    assert!(page(&log, "mine", 10_002, 1).unwrap().is_empty());
    let mut unordered = DeliveryLog::default();
    for seq in [9, 3, 4, 8] {
        unordered.push(event("mine", seq));
    }
    assert!(page(&unordered, "mine", 5, 1).is_err());
}

#[test]
fn audit_and_outbox_seek_independently_after_reopen() {
    use super::super::{Database, DatabaseConfig, tests::input};
    let dir = tempfile::tempdir().unwrap();
    let open = || Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let db = open();
    for (tenant, key) in [
        ("tenant-a", "first"),
        ("tenant-b", "foreign"),
        ("tenant-a", "second"),
    ] {
        let mut observation = input();
        observation.subject = format!("entity:{key}");
        db.ingest(tenant, key, observation).unwrap();
    }
    let verify = |db: &Database| {
        let audit = db.audit("tenant-a", 0, usize::MAX).unwrap();
        assert_eq!(audit.len(), 2);
        let first = audit[0].commit_seq;
        let second = audit[1].commit_seq;
        assert!(first < second);
        assert_eq!(db.audit("tenant-a", first, 1).unwrap()[0].id, audit[1].id);
        assert_eq!(db.audit("tenant-b", first, 1).unwrap().len(), 1);
        assert!(db.audit("tenant-a", first, 0).unwrap().is_empty());
        assert!(db.audit("tenant-a", u64::MAX, 1).unwrap().is_empty());
        assert!(db.audit("unknown", first, 1).unwrap().is_empty());
        let outbox = db.outbox("tenant-a", first, 1).unwrap();
        assert_eq!(outbox.len(), 1);
        assert_eq!(outbox[0].commit_seq, second);
        let state = db.state.read().unwrap();
        assert!(state.delivery.audits.ordered && state.delivery.outbox.ordered);
        (audit[1].id.clone(), outbox[0].id.clone())
    };
    let expected = verify(&db);
    drop(db);
    assert_eq!(verify(&open()), expected);
}
