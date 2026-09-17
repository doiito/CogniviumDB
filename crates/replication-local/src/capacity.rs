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

pub(crate) fn download_growth_upper_bound(payload: u64, ledger: u64, unit: u64) -> Result<u64> {
    round_up(payload, unit)?
        .checked_add(round_up(ledger, unit)?.saturating_mul(2))
        .and_then(|bytes| bytes.checked_add(unit))
        .ok_or_else(capacity_overflow)
}

pub(crate) fn generation_clone_upper_bound(
    file_bytes: impl IntoIterator<Item = u64>,
    directories: usize,
    unit: u64,
) -> Result<u64> {
    let files = file_bytes.into_iter().try_fold(0_u64, |total, bytes| {
        total
            .checked_add(round_up(bytes, unit)?)
            .ok_or_else(capacity_overflow)
    })?;
    let directories = u64::try_from(directories)
        .map_err(|_| capacity_overflow())?
        .checked_mul(unit)
        .ok_or_else(capacity_overflow)?;
    files.checked_add(directories).ok_or_else(capacity_overflow)
}

pub(crate) fn generation_clone_with_growth_upper_bound(
    file_bytes: impl IntoIterator<Item = u64>,
    directories: usize,
    growth_reserve_bytes: u64,
    unit: u64,
) -> Result<u64> {
    generation_clone_upper_bound(file_bytes, directories, unit)?
        .checked_add(round_up(growth_reserve_bytes, unit)?)
        .ok_or_else(capacity_overflow)
}

pub(crate) fn generation_integrity_upper_bound(
    sidecar_bytes: impl IntoIterator<Item = u64>,
    maximum_scratch_allocation_bytes: u64,
    maximum_manifest_bytes: u64,
    unit: u64,
) -> Result<u64> {
    let sidecars = sidecar_bytes.into_iter().try_fold(0_u64, |total, bytes| {
        total
            .checked_add(round_up(bytes, unit)?)
            .ok_or_else(capacity_overflow)
    })?;
    let manifest = round_up(maximum_manifest_bytes, unit)?;
    sidecars
        .checked_add(maximum_scratch_allocation_bytes)
        .and_then(|bytes| bytes.checked_add(unit))
        .and_then(|bytes| bytes.checked_add(manifest))
        .and_then(|bytes| bytes.checked_add(unit))
        .ok_or_else(capacity_overflow)
}

pub(crate) fn round_up(bytes: u64, unit: u64) -> Result<u64> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generation_integrity_capacity_keeps_scratch_live_with_final_sidecars() {
        let unit = 4096;
        let actual = generation_integrity_upper_bound([1, 4097], 3 * unit, 5000, unit).unwrap();
        let sidecars = unit + 2 * unit;
        let directory = unit;
        let manifest = 2 * unit;
        let publication_margin = unit;
        assert_eq!(
            actual,
            sidecars + 3 * unit + directory + manifest + publication_margin
        );
        assert!(generation_integrity_upper_bound([u64::MAX], 1, 1, unit).is_err());
    }
}
