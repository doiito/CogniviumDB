use std::mem::size_of;

use cognivium_common::Result;

use super::limit;

pub(super) fn bytes(count: usize, width: usize, message: &str) -> Result<u64> {
    let value = count
        .checked_mul(width)
        .ok_or_else(|| limit(message))?;
    u64::try_from(value).map_err(|_| limit(message))
}

pub(super) fn vector_bytes<T>(values: &Vec<T>) -> Result<u64> {
    bytes(
        values.capacity(),
        size_of::<T>(),
        "algorithm vector capacity overflow",
    )
}

pub(super) fn add_bytes(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("algorithm scratch byte count overflow"))
}

pub(super) fn ensure_scratch(used: u64, maximum: u64) -> Result<()> {
    if used > maximum {
        return Err(limit("algorithm working set exceeds scratch budget"));
    }
    Ok(())
}
