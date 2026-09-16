use std::path::Path;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{
    RecoveredFrame, WalConfig, WalRecoveryMemory, WalStreamInspection, visit, visit_with_governor,
    visit_with_governor_and_context, visit_with_resources_and_context,
};

#[derive(Debug)]
pub struct WalRangeInspection {
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub wal: WalStreamInspection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCommitRange {
    first: u64,
    last: u64,
}

impl WalCommitRange {
    pub fn new(first: u64, last: u64) -> Result<Self> {
        last.checked_sub(first)
            .and_then(|value| value.checked_add(1))
            .filter(|_| first != 0)
            .ok_or_else(|| {
                range_error(
                    "WAL_RANGE_INVALID",
                    "WAL range must be nonempty and nonzero",
                )
            })?;
        Ok(Self { first, last })
    }

    pub const fn first(self) -> u64 {
        self.first
    }

    pub const fn last(self) -> u64 {
        self.last
    }

    pub const fn record_count(self) -> u64 {
        self.last - self.first + 1
    }
}

pub fn visit_range(
    database_dir: &Path,
    config: &WalConfig,
    range: WalCommitRange,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalRangeInspection> {
    visit_filtered(range, visitor, |callback| {
        visit(database_dir, config, callback)
    })
}

pub fn visit_range_with_governor(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    range: WalCommitRange,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalRangeInspection> {
    visit_filtered(range, visitor, |callback| {
        visit_with_governor(database_dir, config, device_io, callback)
    })
}

pub fn visit_range_with_governor_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    context: IoContext,
    range: WalCommitRange,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalRangeInspection> {
    visit_filtered(range, visitor, |callback| {
        visit_with_governor_and_context(database_dir, config, device_io, context, callback)
    })
}

pub fn visit_range_with_resources_and_context(
    database_dir: &Path,
    config: &WalConfig,
    device_io: &DeviceIoGovernor,
    recovery_memory: &WalRecoveryMemory,
    context: IoContext,
    range: WalCommitRange,
    visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<WalRangeInspection> {
    visit_filtered(range, visitor, |callback| {
        visit_with_resources_and_context(
            database_dir,
            config,
            device_io,
            recovery_memory,
            context,
            callback,
        )
    })
}

fn visit_filtered(
    range: WalCommitRange,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    run: impl FnOnce(&mut dyn FnMut(RecoveredFrame) -> Result<()>) -> Result<WalStreamInspection>,
) -> Result<WalRangeInspection> {
    let first_commit_seq = range.first();
    let last_commit_seq = range.last();
    let expected_count = range.record_count();
    let mut delivered_first = None;
    let mut delivered_last = None;
    let mut delivered_count = 0u64;
    let wal = run(&mut |frame| {
        if frame.commit_seq < first_commit_seq || frame.commit_seq > last_commit_seq {
            return Ok(());
        }
        let sequence = frame.commit_seq;
        visitor(frame)?;
        delivered_first.get_or_insert(sequence);
        delivered_last = Some(sequence);
        delivered_count = delivered_count
            .checked_add(1)
            .ok_or_else(|| range_error("WAL_RANGE_COVERAGE", "WAL range record count overflows"))?;
        Ok(())
    })?;
    let available_first = wal
        .manifest
        .retention_anchor
        .as_ref()
        .map(|anchor| anchor.commit_seq.checked_add(1))
        .unwrap_or(Some(1))
        .ok_or_else(|| {
            range_error(
                "REPLICA_RESEED_REQUIRED",
                "WAL retention anchor exhausts the commit sequence",
            )
        })?;
    if first_commit_seq < available_first {
        return Err(range_error(
            "REPLICA_RESEED_REQUIRED",
            "requested WAL range has already been retained",
        ));
    }
    if last_commit_seq > wal.recovered_head {
        return Err(range_error(
            "REPLICATION_RANGE_AHEAD",
            "requested WAL range extends beyond the pinned head",
        ));
    }
    if delivered_first != Some(first_commit_seq)
        || delivered_last != Some(last_commit_seq)
        || delivered_count != expected_count
    {
        return Err(range_error(
            "WAL_RANGE_COVERAGE",
            "verified WAL scan did not deliver the exact requested range",
        ));
    }
    Ok(WalRangeInspection {
        first_commit_seq,
        last_commit_seq,
        record_count: delivered_count,
        wal,
    })
}

fn range_error(code: &str, message: &str) -> StableError {
    StableError::new(code, message)
}
