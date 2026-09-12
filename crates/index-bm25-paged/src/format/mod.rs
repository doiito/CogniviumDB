mod bytes;
mod data;
mod data_stream;
mod directory;
mod directory_stream;

pub(crate) use bytes::read_source_vec;
pub(crate) use data::{DataIndex, build_data, maximum_data_bytes, verify_data_header};
pub(crate) use data_stream::{DataStreamEmitter, DataStreamSummary, plan_data};
pub(crate) use directory::{DirectoryEntry, EntryKind, validate_entry};
pub(crate) use directory::{
    DirectoryIndex, EntryKey, build_directory, inspect_root_memory, maximum_directory_bytes,
};
pub(crate) use directory_stream::{
    DirectoryStreamEmitter, DirectoryStreamPlan, empty_directory_plan, plan_directory,
};

use cognivium_common::{ResourceBudget, Result, StableError};

pub(crate) struct ReadBudget<'a> {
    caller: &'a mut ResourceBudget,
    remaining_io: u64,
}

impl<'a> ReadBudget<'a> {
    pub(crate) fn new(caller: &'a mut ResourceBudget, maximum_io: u64) -> Self {
        Self {
            caller,
            remaining_io: maximum_io,
        }
    }

    pub(crate) fn consume_io(&mut self, bytes: u64) -> Result<()> {
        self.remaining_io = self.remaining_io.checked_sub(bytes).ok_or_else(|| {
            StableError::new(
                "BUDGET_EXCEEDED",
                "paged full-text provider I/O budget exceeded",
            )
        })?;
        self.caller.consume_io(bytes)
    }

    pub(crate) fn check_deadline(&self) -> Result<()> {
        self.caller.check_deadline()
    }
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}

pub(crate) fn incompatible(message: impl Into<String>) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};

    use super::*;

    #[test]
    fn provider_io_limit_is_independent_of_caller_budget() {
        let mut caller = ResourceBudget::new(10, 1024, Deadline::after(Duration::from_secs(1)));
        let mut provider = ReadBudget::new(&mut caller, 8);
        provider.consume_io(8).unwrap();
        assert_eq!(provider.consume_io(1).unwrap_err().code, "BUDGET_EXCEEDED");
    }
}
