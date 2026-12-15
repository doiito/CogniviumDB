//! Move-only durable data and original charge, with distinct final contracts.
use super::*;
use std::marker::PhantomData;

pub(in crate::engine) struct ResourceContract;
pub(in crate::engine) struct SecurityContract;
pub(in crate::engine) struct KnowledgeContract;

pub(in crate::engine) type PreparedResourceCommit = PreparedCommit<ResourceContract>;
pub(in crate::engine) type PreparedSecurityCommit = PreparedCommit<SecurityContract>;
pub(in crate::engine) type PreparedKnowledgeCommit<D = Option<Deadline>> =
    PreparedCommit<KnowledgeContract, D, crate::engine::knowledge::KnowledgeRecordOwnership>;

impl PreparedSecurityCommit {
    pub(in crate::engine) fn tenant(&self) -> &str {
        &self.tenant
    }
}

pub(in crate::engine) struct PreparedCommit<C, D = Deadline, O = MemoryReservation> {
    pub(super) admission: Admission,
    pub(super) record: DurableRecord,
    pub(super) tenant: String,
    pub(super) idempotency_key: String,
    pub(super) deadline: D,
    pub(super) _contract: PhantomData<C>,
    // The original charge must outlive all data when a whole ticket is dropped.
    pub(super) _planning: O,
}
impl<C, D: Copy + Into<Option<Deadline>>, O> PreparedCommit<C, D, O> {
    pub(in crate::engine) fn original_deadline(&self) -> D {
        self.deadline
    }
    pub(in crate::engine) fn payload_bytes(&self) -> usize {
        self.admission.payload.len()
    }
    pub(in crate::engine) fn original_head(&self) -> u64 {
        self.admission.commit_seq - 1
    }
    pub(in crate::engine) fn needs_storage_pressure(&self) -> bool {
        self.admission.storage.needs_pressure()
    }
    pub(in crate::engine) fn resume_storage_pressure(
        &mut self,
        storage: &LocalStorage,
    ) -> Result<()> {
        self.admission
            .storage
            .resume_pressure(storage, self.deadline.into())
    }
    pub(in crate::engine) fn detach_storage(mut self, storage: &LocalStorage) -> Result<Self> {
        self.admission.storage = self
            .admission
            .storage
            .detach(storage, self.deadline.into())?;
        Ok(self)
    }
    pub(in crate::engine) fn reattach_storage(
        mut self,
        storage: &LocalStorage,
        ready: cognivium_wal::AuthenticatedEncryptedWalFreeze,
    ) -> Result<Self> {
        self.admission.storage = self
            .admission
            .storage
            .reattach(storage, self.deadline.into())?;
        self.admission.wal_append = WalAppend::Local {
            ready: Some(Box::new(ready)),
            deadline: self.deadline.into(),
        };
        Ok(self)
    }
}
