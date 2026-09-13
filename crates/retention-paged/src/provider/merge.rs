use std::cmp::Ordering;

use cognivium_common::{ResourceBudget, Result};

use crate::delta::state::{RetentionDeltaCursor, RetentionDeltaEntry};
use crate::format::RetentionRecord;
use crate::query::RetentionRangeCursor;

use super::semantics::corrupt;

#[derive(Debug)]
struct BaseEntry {
    encoded_key: Vec<u8>,
    record: RetentionRecord,
}

#[derive(Debug)]
pub(super) struct MergedRetentionCursor<'a> {
    base: RetentionRangeCursor<'a>,
    delta: RetentionDeltaCursor,
    base_pending: Option<BaseEntry>,
    delta_pending: Option<RetentionDeltaEntry>,
}

impl<'a> MergedRetentionCursor<'a> {
    pub(super) fn new(base: RetentionRangeCursor<'a>, delta: RetentionDeltaCursor) -> Self {
        Self {
            base,
            delta,
            base_pending: None,
            delta_pending: None,
        }
    }

    pub(super) fn next_record(
        &mut self,
        budget: &mut ResourceBudget,
    ) -> Result<Option<RetentionRecord>> {
        loop {
            self.load_base(budget)?;
            self.load_delta(budget)?;
            match (&self.base_pending, &self.delta_pending) {
                (None, None) => return Ok(None),
                (Some(_), None) => return Ok(self.base_pending.take().map(|entry| entry.record)),
                (None, Some(_)) => {
                    if let Some(record) = self.take_delta()? {
                        return Ok(Some(record));
                    }
                }
                (Some(base), Some(delta)) => {
                    match base.encoded_key.as_slice().cmp(delta.encoded_key()) {
                        Ordering::Less => {
                            return Ok(self.base_pending.take().map(|entry| entry.record));
                        }
                        Ordering::Equal => {
                            self.base_pending.take();
                            if let Some(record) = self.take_delta()? {
                                return Ok(Some(record));
                            }
                        }
                        Ordering::Greater => {
                            if let Some(record) = self.take_delta()? {
                                return Ok(Some(record));
                            }
                        }
                    }
                }
            }
        }
    }

    fn load_base(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        if self.base_pending.is_none()
            && let Some(record) = self.base.next_record(budget)?
        {
            let encoded_key = record.encode_key()?;
            self.base_pending = Some(BaseEntry {
                encoded_key,
                record,
            });
        }
        Ok(())
    }

    fn load_delta(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        if self.delta_pending.is_none()
            && let Some(entry) = self.delta.next()
        {
            budget.consume_candidates(1)?;
            self.delta_pending = Some(entry);
        }
        Ok(())
    }

    fn take_delta(&mut self) -> Result<Option<RetentionRecord>> {
        let entry = self
            .delta_pending
            .take()
            .ok_or_else(|| corrupt("retention merge lost its delta entry"))?;
        let Some(record) = entry.record() else {
            return Ok(None);
        };
        if record.encode_key()?.as_slice() != entry.encoded_key() {
            return Err(corrupt("retention delta entry key changed during merge"));
        }
        Ok(Some(record.clone()))
    }
}
