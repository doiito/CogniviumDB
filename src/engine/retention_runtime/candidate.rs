//! Isolated candidate proof ownership; lifecycle coordination stays in control.
mod existing_switch;
mod first_activation;
use cognivium_common::{ResourceBudget, SharedMemoryBudget, stream_io::DigestWriter};
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_types::CommitSeq;
pub(in crate::engine) use existing_switch::{
    CertifiedExistingRetentionSwitch, PreparedExistingSwitchCandidate,
};
pub(in crate::engine) use first_activation::PreparedFirstActivationCandidate;

use super::open::OpenedRetentionCandidate;
use crate::Result;
use crate::engine::authority::AuthorityRepository;
use crate::engine::persistence::corrupt_message;
use crate::model::{DurableRecord, IntegrationOperation};

/// Only this module can construct it after matching actual durable coverage.
#[must_use]
pub(in crate::engine) struct CertifiedRetentionSwitch {
    pub(super) candidate: OpenedRetentionCandidate,
}

/// Nonprospective observed prefix, certified without inventing a WAL event.
#[must_use]
pub(in crate::engine) struct CertifiedRetentionRefresh {
    pub(super) candidate: OpenedRetentionCandidate,
}

pub(super) fn immutable_identity(record: &RetentionGenerationRecord) -> Result<[u8; 32]> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(
        &mut writer,
        &(
            "cognivium-retention-instance-v1",
            &record.descriptor,
            &record.provider_config,
            record.target_seq,
            record.watermark.base_seq,
            &record.artifact,
        ),
    )
    .map_err(|_| corrupt_message("retention candidate identity encoding failed"))?;
    Ok(writer.finish().0)
}

impl OpenedRetentionCandidate {
    pub(in crate::engine) fn certify_refresh(
        mut self,
        repository: &dyn AuthorityRepository,
        memory: &SharedMemoryBudget,
        budget: &ResourceBudget,
    ) -> Result<CertifiedRetentionRefresh> {
        self.catalog_record
            .validate_for_open(RetentionOpenState::Active, self.durable_head)
            .map_err(super::open::runtime_error)?;
        let prefix = self.prefix.take().ok_or_else(invalid_prefix)?;
        prefix.certify_observed(
            repository,
            &self.provider,
            memory,
            immutable_identity(&self.catalog_record)?,
            self.durable_head,
            budget,
        )?;
        Ok(CertifiedRetentionRefresh { candidate: self })
    }

    pub(in crate::engine) fn advance(
        &mut self,
        repository: &dyn AuthorityRepository,
        memory: &SharedMemoryBudget,
        head: CommitSeq,
        maximum_commits: usize,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let prefix = self.prefix.take().ok_or_else(invalid_prefix)?;
        let authority = &self
            .catalog_record
            .artifact
            .as_ref()
            .ok_or_else(invalid_prefix)?
            .authority;
        let (report, prefix) = prefix.resume(
            repository,
            &self.provider,
            memory,
            immutable_identity(&self.catalog_record)?,
            authority,
            head,
            maximum_commits,
            budget,
        )?;
        self.durable_head = head;
        self.catch_up.examined_commits += report.examined_commits;
        self.catch_up.applied_commits += report.applied_commits;
        self.catch_up.applied_mutations += report.applied_mutations;
        self.catch_up.delta_seq = head;
        self.catch_up.authority_source_digest = report.authority_source_digest;
        self.catch_up.delta_lineage_digest = report.delta_lineage_digest;
        self.prefix = Some(prefix);
        Ok(())
    }

    pub(in crate::engine) fn prepare_switch(
        &mut self,
        record: &DurableRecord,
        memory: &SharedMemoryBudget,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let prefix = self.prefix.take().ok_or_else(invalid_prefix)?;
        let DurableRecord::Integration(integration) = record else {
            return Err(invalid_prefix());
        };
        let activation = match &integration.operation {
            IntegrationOperation::ActivateRetentionGeneration { activation }
                if self.catalog_record.state
                    == cognivium_retention_catalog::RetentionLifecycleState::Ready =>
            {
                activation
            }
            IntegrationOperation::RollbackRetentionGeneration { activation }
                if self.catalog_record.state
                    == cognivium_retention_catalog::RetentionLifecycleState::Retired =>
            {
                activation
            }
            _ => return Err(invalid_prefix()),
        };
        if activation.current != self.catalog_record.descriptor.generation {
            return Err(invalid_prefix());
        }
        let prefix = prefix.prepare_control(
            record,
            &self.provider,
            memory,
            immutable_identity(&self.catalog_record)?,
            budget,
        )?;
        self.catch_up.authority_source_digest = prefix.authority_source_digest();
        self.prefix = Some(prefix);
        self.durable_head = CommitSeq(record.commit_seq());
        self.catch_up.delta_seq = self.durable_head;
        self.catch_up.examined_commits += 1;
        self.catch_up.applied_commits += 1;
        self.catch_up.delta_lineage_digest = self
            .provider
            .delta_target()
            .lineage()
            .map_err(super::open::runtime_error)?
            .digest();
        Ok(())
    }

    pub(in crate::engine) fn certify_switch(
        mut self,
        record: RetentionGenerationRecord,
        repository: &dyn AuthorityRepository,
    ) -> Result<CertifiedRetentionSwitch> {
        let prefix = self.prefix.take().ok_or_else(invalid_prefix)?;
        record
            .validate_for_open(RetentionOpenState::Active, self.durable_head)
            .map_err(super::open::runtime_error)?;
        let identity = immutable_identity(&record)?;
        if identity != immutable_identity(&self.catalog_record)? {
            return Err(invalid_prefix());
        }
        if record
            .clone_admission_bytes()
            .map_err(super::open::runtime_error)?
            > self.catalog_memory.bytes()
        {
            return Err(invalid_prefix());
        }
        prefix.certify_committed(repository, &self.provider, identity, self.durable_head)?;
        self.catalog_record = record;
        Ok(CertifiedRetentionSwitch { candidate: self })
    }
}

fn invalid_prefix() -> crate::Error {
    corrupt_message("retention candidate has no usable verified prefix or switch identity")
}
