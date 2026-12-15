//! Exact prospective record bound to the actual opened candidate, never a report.
use super::*;

#[must_use]
pub(in crate::engine) struct PreparedFirstActivationCandidate {
    candidate: OpenedRetentionCandidate,
    digest: [u8; 32],
}

impl OpenedRetentionCandidate {
    pub(in crate::engine) fn prepare_first_activation(
        mut self,
        record: &DurableRecord,
        memory: &SharedMemoryBudget,
        budget: &mut ResourceBudget,
    ) -> Result<PreparedFirstActivationCandidate> {
        let DurableRecord::Integration(input) = record else {
            return Err(invalid_prefix());
        };
        if !matches!(&input.operation, IntegrationOperation::ActivateRetentionGeneration {activation}
            if activation.previous.is_none()
            && activation.current == self.catalog_record.descriptor.generation
            && self.durable_head.0.checked_add(1)==Some(input.commit_seq))
        {
            return Err(invalid_prefix());
        }
        self.prepare_switch(record, memory, budget)?;
        Ok(PreparedFirstActivationCandidate {
            candidate: self,
            digest: digest(record)?,
        })
    }
}

impl PreparedFirstActivationCandidate {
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
    ) -> Result<CertifiedRetentionSwitch> {
        self.candidate.certify_switch(record, repository)
    }
}

fn digest(record: &DurableRecord) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &("retention-first-activation-v1", record))
        .map_err(|_| invalid_prefix())?;
    Ok(writer.finish().0)
}
