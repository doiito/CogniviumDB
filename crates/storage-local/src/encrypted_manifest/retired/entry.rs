//! A record's original-account charge follows its last shared entry reference.
use super::*;

pub(super) struct PaidRecord {
    record: RetirementRecord,
    account: Option<SharedMemoryBudget>,
    memory: Option<MemoryReservation>,
}

#[derive(Clone)]
pub(super) struct Entry(Arc<PaidRecord>);

impl Entry {
    pub(super) fn record(&self) -> &RetirementRecord {
        &self.0.record
    }

    pub(super) fn paid(
        record: RetirementRecord,
        memory: &SharedMemoryBudget,
        charge: MemoryReservation,
    ) -> Self {
        Self(Arc::new(PaidRecord {
            record,
            account: Some(memory.clone()),
            memory: Some(charge),
        }))
    }

    pub(super) fn is_paid_on(&self, memory: &SharedMemoryBudget) -> bool {
        self.0.memory.is_some()
            && self
                .0
                .account
                .as_ref()
                .is_some_and(|a| a.shares_account(memory))
    }

    pub(super) fn is_unpaid_unique(&self) -> bool {
        Arc::strong_count(&self.0) == 1 && self.0.account.is_none() && self.0.memory.is_none()
    }

    pub(super) fn pay(
        &mut self,
        memory: &SharedMemoryBudget,
        charge: MemoryReservation,
    ) -> Result<()> {
        if !self.is_unpaid_unique() {
            return Err(fee_error());
        }
        let entry = Arc::get_mut(&mut self.0).ok_or_else(fee_error)?;
        entry.account = Some(memory.clone());
        entry.memory = Some(charge);
        Ok(())
    }

    pub(super) fn advance(&mut self, phase: RetirementPhase) -> Result<()> {
        if phase == self.0.record.phase {
            return Ok(());
        }
        let entry = Arc::get_mut(&mut self.0).ok_or_else(fee_error)?;
        if entry.account.is_none() || entry.memory.is_none() {
            return Err(fee_error());
        }
        entry.record.phase = phase;
        Ok(())
    }
}

impl<'de> Deserialize<'de> for Entry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Ok(Self(Arc::new(PaidRecord {
            record: RetirementRecord::deserialize(deserializer)?,
            account: None,
            memory: None,
        })))
    }
}
