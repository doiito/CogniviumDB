//! Bounded receipt chain. A numeric head range alone never certifies replay.
use cogniviumdb::Database;

use super::lifecycle::VerifiedLifecycle;
use crate::error::{AppError, Result};
use crate::window_program::WindowProgram;

#[derive(Debug)]
pub(super) struct LifecycleProgress<'a> {
    program: &'a WindowProgram,
    receipts: [Option<VerifiedLifecycle>; 3],
    next: usize,
}

impl<'a> LifecycleProgress<'a> {
    pub(super) fn new(program: &'a WindowProgram) -> Result<Self> {
        let plan = program.maintenance_plan()?;
        // Validate the exact suffix before any lifecycle side effect.
        for action in plan.actions() {
            action.mutations(program)?;
        }
        Ok(Self {
            program,
            receipts: [None, None, None],
            next: 0,
        })
    }

    pub(super) fn record(&mut self, receipt: VerifiedLifecycle) -> Result<()> {
        let expected = self
            .program
            .maintenance_plan()?
            .actions()
            .nth(self.next)
            .ok_or_else(|| AppError::corrupt("lifecycle receipt exceeds the window plan"))?;
        if receipt.action() != *expected
            || receipt.request_digest() != self.program.request_digest()
        {
            return Err(AppError::corrupt(
                "lifecycle receipt is duplicated or out of order",
            ));
        }
        let target = self
            .receipts
            .get_mut(self.next)
            .ok_or_else(|| AppError::limit("lifecycle receipt count exceeds its bound"))?;
        *target = Some(receipt);
        self.next += 1;
        Ok(())
    }

    pub(super) fn finish(self, database: &Database) -> Result<CompletedLifecycles> {
        let required = self.program.maintenance_plan()?.actions().count();
        if self.next != required || self.receipts[..required].iter().any(Option::is_none) {
            return Err(AppError::corrupt(
                "window lacks an exact receipt for every planned lifecycle",
            ));
        }
        let head = self.program.database_head_after();
        if database.metrics()?.commit_seq != head {
            return Err(AppError::corrupt(
                "lifecycle replay did not converge to the exact window head",
            ));
        }
        for receipt in self.receipts.into_iter().flatten() {
            receipt.validate_at(database, head)?;
        }
        let completed = CompletedLifecycles {
            head,
            request_digest: self.program.request_digest(),
        };
        completed.validate_for(database, self.program)?;
        Ok(completed)
    }
}

/// Only a complete ordered response chain and exact final frontier can create this.
#[derive(Debug)]
pub(super) struct CompletedLifecycles {
    head: u64,
    request_digest: [u8; 32],
}

impl CompletedLifecycles {
    pub(super) fn validate_for(&self, database: &Database, program: &WindowProgram) -> Result<()> {
        if program.request_digest() != self.request_digest
            || program.database_head_after() != self.head
            || database.metrics()?.commit_seq != self.head
        {
            return Err(AppError::corrupt(
                "database head changed after lifecycle completion proof",
            ));
        }
        Ok(())
    }
}
