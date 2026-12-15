//! Linear, process-local evidence. Never a durable artifact-health certificate.
use std::sync::{Arc, Weak};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_retention_api::delta::{RetentionDeltaBatch, RetentionMutableProvider};

use super::*;

#[derive(Debug)]
pub(in crate::engine) struct VerifiedRetentionPrefix {
    instance: Weak<dyn RetentionMutableProvider>,
    memory: SharedMemoryBudget,
    identity: [u8; 32],
    base: CommitSeq,
    base_digest: [u8; 32],
    head: CommitSeq,
    source_digest: [u8; 32],
    lineage: RetentionDeltaLineage,
    config: RetentionCatchUpConfig,
    deadline: Deadline,
    remaining_candidates: usize,
    remaining_io_bytes: u64,
    prospective: bool,
    _memory: MemoryReservation,
}

impl VerifiedRetentionPrefix {
    pub(in crate::engine) fn authority_source_digest(&self) -> Digest {
        Digest::from_blake3_bytes(self.source_digest)
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn verify(
        repository: &dyn AuthorityRepository,
        provider: &Arc<dyn RetentionMutableProvider>,
        memory: &SharedMemoryBudget,
        identity: [u8; 32],
        authority: &RetentionAuthorityBinding,
        head: CommitSeq,
        config: RetentionCatchUpConfig,
        budget: &mut ResourceBudget,
    ) -> Result<(RetentionCatchUpReport, Self)> {
        let reservation = memory.reserve(size_of::<Self>()).map_err(common_error)?;
        let report = catch_up_retention_delta(
            repository,
            provider.delta_target(),
            memory,
            authority,
            head,
            config,
            budget.deadline(),
            budget,
        )?;
        let lineage = provider.delta_target().lineage().map_err(common_error)?;
        if lineage.watermark() != head || lineage.digest() != report.delta_lineage_digest {
            return Err(corrupt_message(
                "retention prefix changed after verification",
            ));
        }
        let proof = Self {
            instance: Arc::downgrade(provider),
            memory: memory.clone(),
            identity,
            base: report.base_seq,
            base_digest: decode_blake3_digest(&authority.source_digest)?,
            head,
            source_digest: decode_blake3_digest(&report.authority_source_digest)?,
            lineage,
            config,
            deadline: budget.deadline(),
            remaining_candidates: budget.remaining_candidates(),
            remaining_io_bytes: budget.remaining_io_bytes(),
            prospective: false,
            _memory: reservation,
        };
        Ok((report, proof))
    }

    fn check(
        &self,
        provider: &Arc<dyn RetentionMutableProvider>,
        memory: &SharedMemoryBudget,
        identity: [u8; 32],
        budget: &ResourceBudget,
    ) -> Result<()> {
        budget.check_deadline().map_err(common_error)?;
        self.deadline.check().map_err(common_error)?;
        let target = provider.delta_target();
        if !Weak::ptr_eq(&self.instance, &Arc::downgrade(provider))
            || !self.memory.shares_account(memory)
            || !target.shares_parent_memory(memory)
            || self.identity != identity
            || self.base != target.base_seq()
            || self.head != target.watermark()
            || provider.watermark().base_seq != self.base
            || provider.watermark().delta_seq != self.head
            || self.lineage != target.lineage().map_err(common_error)?
            || budget.deadline() > self.deadline
            || budget.remaining_candidates() > self.remaining_candidates
            || budget.remaining_io_bytes() > self.remaining_io_bytes
        {
            return Err(corrupt_message(
                "retention verified prefix identity or ledger changed",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn resume(
        mut self,
        repository: &dyn AuthorityRepository,
        provider: &Arc<dyn RetentionMutableProvider>,
        memory: &SharedMemoryBudget,
        identity: [u8; 32],
        authority: &RetentionAuthorityBinding,
        head: CommitSeq,
        maximum_commits: usize,
        budget: &mut ResourceBudget,
    ) -> Result<(RetentionCatchUpReport, Self)> {
        self.check(provider, memory, identity, budget)?;
        if self.prospective
            || head < self.head
            || maximum_commits == 0
            || maximum_commits > self.config.maximum_commits
            || authority.head != self.base.0
            || decode_blake3_digest(&authority.source_digest)? != self.base_digest
        {
            return Err(corrupt_message(
                "retention prefix resume range or phase is invalid",
            ));
        }
        let report = if head == self.head {
            // No history lookup, source reprojection, or full-overlay scan.
            RetentionCatchUpReport {
                base_seq: self.base,
                previous_delta_seq: self.head,
                delta_seq: self.head,
                examined_commits: 0,
                applied_commits: 0,
                applied_mutations: 0,
                authority_source_digest: Digest::from_blake3_bytes(self.source_digest),
                delta_lineage_digest: self.lineage.digest(),
            }
        } else {
            catch_up_inner(
                repository,
                provider.delta_target(),
                memory,
                authority,
                head,
                RetentionCatchUpConfig {
                    maximum_commits,
                    ..self.config
                },
                budget.deadline(),
                budget,
                Some(VerifiedStart {
                    head: self.head,
                    source_digest: self.source_digest,
                    lineage: self.lineage,
                }),
            )?
        };
        self.head = report.delta_seq;
        self.source_digest = decode_blake3_digest(&report.authority_source_digest)?;
        self.lineage = provider.delta_target().lineage().map_err(common_error)?;
        self.record_ledger(budget);
        Ok((report, self))
    }

    /// Only an exact next lifecycle record may be prepared prospectively.
    pub(in crate::engine) fn prepare_control(
        mut self,
        record: &DurableRecord,
        provider: &Arc<dyn RetentionMutableProvider>,
        memory: &SharedMemoryBudget,
        identity: [u8; 32],
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        self.check(provider, memory, identity, budget)?;
        let DurableRecord::Integration(integration) = record else {
            return Err(corrupt_message(
                "retention switch requires an integration record",
            ));
        };
        let activation = match &integration.operation {
            crate::model::IntegrationOperation::ActivateRetentionGeneration { activation }
            | crate::model::IntegrationOperation::RollbackRetentionGeneration { activation } => {
                activation
            }
            _ => {
                return Err(corrupt_message(
                    "retention prospective record is not a switch",
                ));
            }
        };
        let head = CommitSeq(record.commit_seq());
        if self.prospective
            || self.head.0.checked_add(1) != Some(head.0)
            || activation.commit_seq != head
            || activation.verified_through != head
        {
            return Err(corrupt_message(
                "retention prospective record is not the exact next commit",
            ));
        }
        budget.consume_candidates(1).map_err(common_error)?;
        let mut source = AuthorityProjectionSourceDigest::resume(self.head.0, self.source_digest);
        source.append_record(record)?;
        let prepared = PreparedRetentionDeltaBatch::prepare(
            &RetentionDeltaBatch::empty(self.head, head),
            self.config.maximum_mutations_per_commit,
            memory,
            budget.deadline(),
        )
        .map_err(common_error)?;
        let lineage = self
            .lineage
            .advance(&prepared, budget.deadline())
            .map_err(common_error)?;
        provider
            .delta_target()
            .apply_prepared(prepared, budget.deadline())
            .map_err(common_error)?;
        if provider.delta_target().lineage().map_err(common_error)? != lineage {
            return Err(corrupt_message("retention prospective lineage disagrees"));
        }
        self.head = head;
        self.source_digest = source.digest();
        self.lineage = lineage;
        self.prospective = true;
        self.record_ledger(budget);
        Ok(self)
    }

    /// Consume nonprospective evidence against an already durable fixed head.
    pub(in crate::engine) fn certify_observed(
        self,
        repository: &dyn AuthorityRepository,
        provider: &Arc<dyn RetentionMutableProvider>,
        memory: &SharedMemoryBudget,
        identity: [u8; 32],
        head: CommitSeq,
        budget: &ResourceBudget,
    ) -> Result<()> {
        self.check(provider, memory, identity, budget)?;
        if self.prospective || self.head != head {
            return Err(corrupt_message(
                "retention observed prefix phase or head disagrees",
            ));
        }
        let actual = repository
            .capture_authority(head.0, head.0)?
            .projection_source()?;
        budget.check_deadline().map_err(common_error)?;
        if actual.head() != head.0 || actual.digest() != self.source_digest {
            return Err(corrupt_message(
                "retention observed prefix differs from durable authority",
            ));
        }
        Ok(())
    }

    /// Post-WAL: cannot be cancelled; compare the actual published authority.
    pub(in crate::engine) fn certify_committed(
        self,
        repository: &dyn AuthorityRepository,
        provider: &Arc<dyn RetentionMutableProvider>,
        identity: [u8; 32],
        head: CommitSeq,
    ) -> Result<()> {
        if !self.prospective
            || self.head != head
            || self.identity != identity
            || !Weak::ptr_eq(&self.instance, &Arc::downgrade(provider))
            || provider.delta_target().lineage().map_err(common_error)? != self.lineage
            || provider.watermark().delta_seq != head
        {
            return Err(corrupt_message(
                "retention committed candidate identity disagrees",
            ));
        }
        let actual = repository
            .capture_authority(head.0, head.0)?
            .projection_source()?;
        if actual.head() != head.0 || actual.digest() != self.source_digest {
            return Err(corrupt_message(
                "retention exact prepared record differs from durable authority",
            ));
        }
        Ok(())
    }

    fn record_ledger(&mut self, budget: &ResourceBudget) {
        self.remaining_candidates = budget.remaining_candidates();
        self.remaining_io_bytes = budget.remaining_io_bytes();
    }
}
