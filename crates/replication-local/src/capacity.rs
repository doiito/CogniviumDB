use cognivium_common::Result;

use crate::error;

pub(crate) fn package_upper_bound(payload: u64, manifest: u64, unit: u64) -> Result<u64> {
    round_up(payload, unit)?
        .checked_add(round_up(manifest, unit)?)
        .and_then(|bytes| bytes.checked_add(unit.saturating_mul(2)))
        .ok_or_else(capacity_overflow)
}

pub(crate) fn file_publication_upper_bound(bytes: u64, unit: u64) -> Result<u64> {
    round_up(bytes, unit)?
        .checked_add(unit)
        .ok_or_else(capacity_overflow)
}

fn round_up(bytes: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(error(
            "REPLICATION_CAPACITY_LIMIT",
            "filesystem allocation unit must be nonzero",
        ));
    }
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit * unit)
        .ok_or_else(capacity_overflow)
}

fn capacity_overflow() -> cognivium_common::StableError {
    error(
        "REPLICATION_CAPACITY_LIMIT",
        "replication capacity upper bound overflows",
    )
}
