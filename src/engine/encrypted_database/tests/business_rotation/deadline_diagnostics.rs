//! Opt-in observation of the unchanged retry after its original expiry test.
use super::cases::{Case, Kind};
use super::*;
use crate::engine::test_native_wait::sampler::Sampler;
use std::sync::atomic::Ordering;
use std::time::Instant;

pub(super) fn retry(f: &Fixture, kind: Kind, original: &Case) -> Result<(u64, bool)> {
    let enabled =
        std::env::var_os("COGNIVIUM_NATIVE_WAIT_DIAGNOSTIC").is_some_and(|value| value == "1");
    if !enabled {
        return original.execute(&f.db, "expired-business");
    }
    let request_deadline_ms = match original {
        Case::Adjudication(_, request) => Some(request.deadline_ms),
        Case::Consolidation(request) => Some(request.deadline_ms),
        Case::Ttl(request) => Some(request.deadline_ms),
        _ => None,
    };
    let before = f.db.metrics().map(|m| {
        (
            m.ready,
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.transaction_memory.used,
            m.consolidation_memory.memory.used,
            m.device_io,
        )
    });
    let calls_before = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    let native = Sampler::start(
        true,
        "business-deadline-retry",
        "business-retry-native-observer",
    );
    let started = Instant::now();
    let outcome = original.execute(&f.db, "expired-business");
    let api_elapsed = started.elapsed();
    let native = native.map(Sampler::finish);
    let after = f.db.metrics().map(|m| {
        (
            m.ready,
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.transaction_memory.used,
            m.consolidation_memory.memory.used,
            m.device_io,
        )
    });
    let calls_after = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    eprintln!(
        "business-deadline-retry kind={kind:?} request_deadline_ms={request_deadline_ms:?} elapsed_us={} calls_before={calls_before:?} calls_after={calls_after:?} before={before:?} after={after:?} result={outcome:?} native={native:?}",
        api_elapsed.as_micros()
    );
    outcome
}
