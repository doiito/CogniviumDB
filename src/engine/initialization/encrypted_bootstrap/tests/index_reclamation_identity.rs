//! Real maximum API identity with escaped UTF-8, pressure and committed replay.
use super::*;
use std::sync::atomic::AtomicUsize;

#[test]
fn reclaim_maximum_escaped_key_replays_with_original_account_full_and_rejects_one_extra_byte() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let key = format!("{}ab", "\0\n\"\\租户".repeat(51));
    assert_eq!(key.len(), 512);
    let head = f.runtime.heads().unwrap().0;
    let committed = f
        .runtime
        .reclaim_index_generations("system", "claim-fulltext", &key, &request())
        .unwrap();
    assert_eq!(committed.transaction.commit_seq, head + 1);
    assert_eq!(committed.reclaimed_generations, [2]);
    assert_eq!(committed.physical_pending, 0);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    assert_eq!(account.usage().used, 0);
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let generated = calls.clone();
    f.provider.set_generate_hook(Arc::new(move |_| {
        generated.fetch_add(1, Ordering::SeqCst);
        panic!("maximum key cached replay must not call any provider");
    }));
    let decrypted = calls.clone();
    f.provider.set_decrypt_hook(Arc::new(move |_| {
        decrypted.fetch_add(1, Ordering::SeqCst);
        panic!("maximum key cached replay must not call any provider");
    }));
    let replay = f
        .runtime
        .reclaim_index_generations("system", "claim-fulltext", &key, &request())
        .unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.id, "claim-fulltext");
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(
        replay.transaction.commit_seq,
        committed.transaction.commit_seq
    );
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let io = || {
        f.device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .map(|class| class.admitted_total)
            .sum::<u64>()
    };
    let before = io();
    let oversized = format!("{key}x");
    assert_eq!(oversized.len(), 513);
    assert!(matches!(
        f.runtime
            .reclaim_index_generations("system", "claim-fulltext", &oversized, &request()),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(io(), before);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(account.usage().used, account.usage().limit - 1);
    drop(pressure);
    assert_eq!(account.usage().used, 0);
    assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
}
