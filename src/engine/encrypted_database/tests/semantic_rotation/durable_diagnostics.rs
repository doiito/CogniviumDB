//! Observe the original fault once; no substitute request, clock or recovery.
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::test_native_wait::sampler::Sampler;
use std::time::Instant;

pub(super) struct ObservedFault {
    pub result: Result<(u64, bool)>,
    pub intended: bool,
}

pub(super) fn execute(
    f: &Fixture,
    case: &Case,
    kind: Kind,
    fault: CommitFault,
    old_head: u64,
) -> ObservedFault {
    let enabled =
        std::env::var_os("COGNIVIUM_NATIVE_WAIT_DIAGNOSTIC").is_some_and(|value| value == "1");
    let before = f.db.metrics().map(|m| {
        (
            m.ready,
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.transaction_memory.used,
            m.device_io,
        )
    });
    let calls_before = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    let native = Sampler::start(
        enabled,
        "semantic-durable",
        "semantic-durable-native-observer",
    );
    let started = Instant::now();
    let result = case.execute_fault(&f.db, "fault-semantic", fault);
    let elapsed = started.elapsed();
    let native = native.map(Sampler::finish);
    let expected = match fault {
        CommitFault::AfterWalAppend => (
            "ENCRYPTED_COMMIT_STORAGE_PENDING",
            "injected failure after encrypted WAL append",
        ),
        CommitFault::AfterStateApply => (
            "ENCRYPTED_COMMIT_DERIVED_STATE_PENDING",
            "injected failure after encrypted State apply and before derived state",
        ),
        _ => unreachable!("original semantic durable fault matrix has two fault points"),
    };
    let intended = matches!(&result, Err(Error::RecoveryRequired { code, message })
        if code == expected.0 && message == expected.1);
    let after = f.db.metrics().map(|m| {
        (
            m.ready,
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.transaction_memory.used,
            m.device_io,
        )
    });
    let calls_after = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    eprintln!(
        "semantic-durable kind={kind:?} fault={fault:?} phase=execute original_head={old_head} elapsed_us={} intended_fault_reached={intended} calls_before={calls_before:?} calls_after={calls_after:?} before={before:?} after={after:?} result={result:?} native={native:?}",
        elapsed.as_micros()
    );
    ObservedFault { result, intended }
}

pub(super) fn reopened(
    f: &Fixture,
    kind: Kind,
    fault: CommitFault,
    expected_head: u64,
    intended: bool,
) {
    let actual = f.db.metrics().map(|m| {
        (
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.ready,
            m.transaction_memory.used,
        )
    });
    eprintln!(
        "semantic-durable kind={kind:?} fault={fault:?} phase=reopen expected_head={expected_head} intended_fault_reached={intended} actual={actual:?}"
    );
}
