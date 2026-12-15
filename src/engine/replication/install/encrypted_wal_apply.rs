use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_replication_encrypted_local::EncryptedPackageSource;
use cognivium_replication_local::{package_reader_memory_upper_bound, visit_verified_package};

use super::super::*;
use super::plan::FrozenInstallPlan;
use super::wal_apply::WalApplyReceipt;

pub(super) fn apply_encrypted_frozen_plan(
    config: DatabaseConfig,
    runtime: DatabaseRuntime,
    source: &EncryptedPackageSource,
    plan: &FrozenInstallPlan,
    apply_memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<WalApplyReceipt> {
    deadline.check().map_err(replication_error)?;
    let canonical_bytes =
        usize::try_from(plan.summary.maximum_decoded_page_bytes).map_err(|_| {
            Error::InvalidInput(
                "encrypted replication page exceeds the installer address space".into(),
            )
        })?;
    let mut page_bytes = 0_usize;
    for batch in &plan.batches {
        page_bytes =
            page_bytes.max(package_reader_memory_upper_bound(batch).map_err(replication_error)?);
    }
    let admitted_bytes = canonical_bytes
        .checked_add(page_bytes)
        .ok_or_else(|| Error::InvalidInput("encrypted replica apply memory overflows".into()))?;
    let _apply_reservation = apply_memory
        .reserve(admitted_bytes)
        .map_err(replication_error)?;
    let page_memory = SharedMemoryBudget::new(page_bytes);
    let mut canonical_buffer = Vec::new();
    canonical_buffer
        .try_reserve_exact(canonical_bytes)
        .map_err(|_| Error::Backpressure {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: "encrypted canonical comparison buffer allocation failed".into(),
        })?;
    canonical_buffer.resize(canonical_bytes, 0);

    let mut wal =
        EncryptedDatabase::open_offline_wal_append_owner(config, runtime, plan.summary.start_head)?;
    let mut expected_commit =
        plan.summary.start_head.checked_add(1).ok_or_else(|| {
            Error::InvalidInput("encrypted replica WAL sequence is exhausted".into())
        })?;
    let mut packages = 0_usize;
    let mut records = 0_u64;
    let mut encoded_bytes = 0_u64;
    for batch in &plan.batches {
        deadline.check().map_err(replication_error)?;
        let mut callback_error = None;
        let result = visit_verified_package(
            source,
            batch,
            &page_memory,
            deadline,
            |commit_seq, payload| {
                if commit_seq != expected_commit {
                    return Err(StableError::new(
                        "REPLICATION_APPLY_SEQUENCE",
                        "encrypted package record differs from the frozen sequence",
                    ));
                }
                if let Err(error) =
                    wal.append_canonical_payload(commit_seq, payload, &mut canonical_buffer)
                {
                    callback_error = Some(error);
                    return Err(StableError::new(
                        "REPLICATION_WAL_APPEND",
                        "encrypted WAL rejected a verified package record",
                    ));
                }
                expected_commit = expected_commit.checked_add(1).ok_or_else(|| {
                    StableError::new(
                        "REPLICATION_APPLY_SEQUENCE",
                        "encrypted replication WAL sequence overflows",
                    )
                })?;
                Ok(())
            },
        );
        let receipt = match callback_error {
            Some(error) => return Err(error),
            None => result.map_err(replication_error)?,
        };
        packages = packages
            .checked_add(1)
            .ok_or_else(|| apply_overflow("package"))?;
        records = records
            .checked_add(receipt.record_count)
            .ok_or_else(|| apply_overflow("record"))?;
        encoded_bytes = encoded_bytes
            .checked_add(receipt.encoded_bytes)
            .ok_or_else(|| apply_overflow("encoded byte"))?;
    }
    deadline.check().map_err(replication_error)?;
    if packages != plan.summary.packages
        || records != plan.summary.records
        || encoded_bytes != plan.summary.encoded_bytes
        || wal.head() != plan.summary.target_head
        || plan.final_receiver.installed_head != plan.summary.target_head
        || page_memory.usage().used != 0
    {
        return Err(corrupt_message(
            "encrypted WAL apply receipt differs from frozen install plan",
        ));
    }
    Ok(WalApplyReceipt {
        start_head: plan.summary.start_head,
        target_head: plan.summary.target_head,
        packages,
        records,
        encoded_bytes,
        wal_head: wal.head(),
        apply_memory_peak_bytes: apply_memory.usage().peak,
    })
}

fn apply_overflow(label: &str) -> Error {
    Error::InvalidInput(format!("encrypted replica apply {label} count overflows"))
}
