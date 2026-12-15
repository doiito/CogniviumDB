//! Actual prospective Some/rollback candidate, tied to its complete WAL payload.
use super::*;
use cognivium_retention_catalog::RetentionLifecycleState;

#[must_use]
pub(in crate::engine) struct PreparedExistingSwitchCandidate {
    candidate: OpenedRetentionCandidate,
    digest: [u8; 32],
}

#[must_use]
pub(in crate::engine) struct CertifiedExistingRetentionSwitch {
    pub(in crate::engine::retention_runtime) certified: CertifiedRetentionSwitch,
    pub(in crate::engine::retention_runtime) digest: [u8; 32],
}

impl OpenedRetentionCandidate {
    pub(in crate::engine) fn prepare_existing_switch(
        mut self,
        record: &DurableRecord,
        memory: &SharedMemoryBudget,
        budget: &mut ResourceBudget,
    ) -> Result<PreparedExistingSwitchCandidate> {
        let DurableRecord::Integration(input) = record else {
            return Err(invalid_prefix());
        };
        let activation = match &input.operation {
            IntegrationOperation::ActivateRetentionGeneration { activation }
                if self.catalog_record.state == RetentionLifecycleState::Ready =>
            {
                activation
            }
            IntegrationOperation::RollbackRetentionGeneration { activation }
                if self.catalog_record.state == RetentionLifecycleState::Retired =>
            {
                activation
            }
            _ => return Err(invalid_prefix()),
        };
        if activation.previous.is_none()
            || activation.previous == Some(activation.current)
            || activation.current != self.catalog_record.descriptor.generation
            || self.durable_head.0.checked_add(1) != Some(input.commit_seq)
            || activation.commit_seq.0 != input.commit_seq
            || activation.verified_through != activation.commit_seq
        {
            return Err(invalid_prefix());
        }
        self.prepare_switch(record, memory, budget)?;
        Ok(PreparedExistingSwitchCandidate {
            candidate: self,
            digest: digest(record)?,
        })
    }
}

impl PreparedExistingSwitchCandidate {
    pub(in crate::engine) fn require_record(&self, record: &DurableRecord) -> Result<()> {
        if self.digest != digest(record)? || self.candidate.durable_head.0 != record.commit_seq() {
            return Err(invalid_prefix());
        }
        Ok(())
    }

    pub(in crate::engine) fn certify(
        self,
        record: RetentionGenerationRecord,
        repository: &dyn AuthorityRepository,
    ) -> Result<CertifiedExistingRetentionSwitch> {
        Ok(CertifiedExistingRetentionSwitch {
            certified: self.candidate.certify_switch(record, repository)?,
            digest: self.digest,
        })
    }
}

fn digest(record: &DurableRecord) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record).map_err(|_| invalid_prefix())?;
    Ok(writer.finish().0)
}
