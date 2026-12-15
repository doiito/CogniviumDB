//! Actual public input and first/second admission boundaries.
use super::*;

mod contention;
mod input;
mod quote;

fn begin(f: &Fixture) -> u64 {
    f.db.register_retention_generation(
        "system",
        "bound-register",
        &register(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap()
    .view()
    .commit_seq
}

fn execute(
    db: &EncryptedDatabase,
    request: &RetentionBuildRequest,
) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
    db.build_retention_generation(
        "system",
        1,
        "bound-build",
        request,
        &scope(),
        Deadline::unbounded(),
    )
}

fn assert_no_outputs(f: &Fixture, head: u64, outputs: usize, wal: usize) {
    assert_eq!(f.db.commit_seq().unwrap(), head);
    assert_eq!(f.provider.outputs.load(Ordering::SeqCst), outputs);
    assert_eq!(f.provider.wal.load(Ordering::SeqCst), wal);
    f.db.ready().unwrap();
}
