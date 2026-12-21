use std::io;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::ArtifactByteSource;

#[derive(Debug)]
pub struct PagedSparseReadBudget<'a> {
    caller: &'a mut ResourceBudget,
    initial_provider_io: u64,
    remaining_provider_io: u64,
}

impl<'a> PagedSparseReadBudget<'a> {
    pub fn new(caller: &'a mut ResourceBudget, maximum_provider_io: u64) -> Result<Self> {
        if maximum_provider_io == 0 {
            return Err(limit("paged sparse provider I/O limit must be positive"));
        }
        caller.check_deadline()?;
        Ok(Self {
            caller,
            initial_provider_io: maximum_provider_io,
            remaining_provider_io: maximum_provider_io,
        })
    }

    pub fn consume_io(&mut self, bytes: u64) -> Result<()> {
        let remaining = self
            .remaining_provider_io
            .checked_sub(bytes)
            .ok_or_else(|| {
                StableError::new(
                    "BUDGET_EXCEEDED",
                    "paged sparse provider I/O budget exceeded",
                )
            })?;
        self.caller.consume_io(bytes)?;
        self.remaining_provider_io = remaining;
        Ok(())
    }

    pub fn check_deadline(&self) -> Result<()> {
        self.caller.check_deadline()
    }

    pub const fn remaining_provider_io(&self) -> u64 {
        self.remaining_provider_io
    }

    pub(crate) fn remaining_io(&self) -> u64 {
        self.remaining_provider_io
            .min(self.caller.remaining_io_bytes())
    }

    pub const fn consumed_provider_io(&self) -> u64 {
        self.initial_provider_io - self.remaining_provider_io
    }
}

pub(crate) fn read_source(
    source: &dyn ArtifactByteSource,
    offset: u64,
    length: usize,
    budget: &mut PagedSparseReadBudget<'_>,
) -> Result<Vec<u8>> {
    if length == 0 {
        budget.check_deadline()?;
        return Ok(Vec::new());
    }
    let mut output = allocate_range(source, offset, length, budget)?;
    source
        .read_exact_at(offset, &mut output)
        .map_err(source_error)?;
    Ok(output)
}

impl PagedSparseReadBudget<'_> {
    pub(crate) fn deadline(&self) -> cognivium_common::Deadline {
        self.caller.deadline()
    }
}

pub(crate) fn allocate_range(
    source: &dyn ArtifactByteSource,
    offset: u64,
    length: usize,
    budget: &mut PagedSparseReadBudget<'_>,
) -> Result<Vec<u8>> {
    let length_u64 =
        u64::try_from(length).map_err(|_| limit("artifact range length does not fit u64"))?;
    let end = offset
        .checked_add(length_u64)
        .ok_or_else(|| corrupt("artifact read range overflows"))?;
    if end > source.len() {
        return Err(corrupt("artifact source is truncated"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit("artifact range allocation failed"))?;
    output.resize(length, 0);
    budget.consume_io(length_u64)?;
    Ok(output)
}

pub(crate) fn source_error(error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        stable.clone()
    } else {
        StableError::new("PAGED_SPARSE_IO", error.to_string())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    #[test]
    fn provider_and_caller_io_limits_fail_without_cross_budget_drift() {
        let mut caller = ResourceBudget::new(1, 10, Deadline::after(Duration::from_secs(1)));
        {
            let mut provider = PagedSparseReadBudget::new(&mut caller, 5).unwrap();
            assert_eq!(provider.consume_io(6).unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(provider.remaining_provider_io(), 5);
        }
        assert_eq!(caller.remaining_io_bytes(), 10);

        let mut caller = ResourceBudget::new(1, 5, Deadline::after(Duration::from_secs(1)));
        {
            let mut provider = PagedSparseReadBudget::new(&mut caller, 10).unwrap();
            assert_eq!(provider.consume_io(6).unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(provider.remaining_provider_io(), 10);
        }
        assert_eq!(caller.remaining_io_bytes(), 5);
    }
}
