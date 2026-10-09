//! Allocation admission before Storage preparation or WAL, under commit gate.
use super::*;
use cognivium_retention_catalog::{PreparedRetentionCatalogMutation, RetentionCatalog};

#[derive(Debug)]
pub(super) struct CatalogAdmission {
    commit_seq: u64,
    prepared: PreparedRetentionCatalogMutation,
}

pub(super) fn prepare(
    catalog: &RetentionCatalog,
    operation: &IntegrationOperation,
    commit_seq: u64,
) -> Result<Option<CatalogAdmission>> {
    let prepared = match operation {
        IntegrationOperation::RegisterRetentionGeneration { generation } => {
            retention_catalog::validate_build_prefix(generation, commit_seq)?;
            catalog.prepare_register(generation)
        }
        IntegrationOperation::PublishRetentionGeneration { generation } => {
            retention_catalog::validate_ready_prefix(generation, commit_seq)?;
            catalog.prepare_ready(generation)
        }
        IntegrationOperation::FailRetentionGeneration {
            generation,
            failure_code,
        } => catalog.prepare_failed(Generation(*generation), failure_code),
        _ => return Ok(None),
    }
    .map_err(retention_catalog::catalog_error)?;
    Ok(Some(CatalogAdmission {
        commit_seq,
        prepared,
    }))
}

impl CatalogAdmission {
    pub(super) fn validate(&self, operation: &IntegrationOperation, commit_seq: u64) -> Result<()> {
        let matches = match operation {
            IntegrationOperation::RegisterRetentionGeneration { generation } => {
                self.prepared.matches_register(generation)
            }
            IntegrationOperation::PublishRetentionGeneration { generation } => {
                self.prepared.matches_ready(generation)
            }
            IntegrationOperation::FailRetentionGeneration {
                generation,
                failure_code,
            } => self
                .prepared
                .matches_failed(Generation(*generation), failure_code),
            _ => false,
        };
        if self.commit_seq != commit_seq || !matches {
            return Err(corrupt_message(
                "retention admission differs from durable operation or commit",
            ));
        }
        Ok(())
    }

    pub(super) fn apply(
        self,
        catalog: &RetentionCatalog,
        operation: &IntegrationOperation,
        commit_seq: u64,
    ) -> Result<(String, u64)> {
        self.validate(operation, commit_seq)?;
        let generation = match operation {
            IntegrationOperation::RegisterRetentionGeneration { generation }
            | IntegrationOperation::PublishRetentionGeneration { generation } => {
                generation.descriptor.generation
            }
            IntegrationOperation::FailRetentionGeneration { generation, .. } => {
                Generation(*generation)
            }
            _ => return Err(corrupt_message("unexpected retention admission operation")),
        };
        catalog
            .apply_prepared(self.prepared)
            .map_err(retention_catalog::catalog_error)?;
        Ok(retention_catalog::identity(generation))
    }
}
