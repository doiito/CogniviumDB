use cogniviumdb::{
    Database, Deadline, RetentionDiscardFailedRequest, RetentionManageScope,
    RetentionReclaimRequest, RetentionTerminalReceipt,
};

#[test]
fn public_terminal_methods_have_provider_neutral_typed_receipts() {
    type Reclaim = fn(
        &Database,
        &str,
        &str,
        &RetentionReclaimRequest,
        &RetentionManageScope,
        Deadline,
    ) -> cogniviumdb::error::Result<RetentionTerminalReceipt>;
    type Discard = fn(
        &Database,
        &str,
        &str,
        &RetentionDiscardFailedRequest,
        &RetentionManageScope,
        Deadline,
    ) -> cogniviumdb::error::Result<RetentionTerminalReceipt>;
    let _: Reclaim = Database::reclaim_retention_generations;
    let _: Discard = Database::discard_failed_retention_generations;
}
