//! Allocation admission before Storage preparation or WAL, under commit gate.
use super::*;
use cognivium_retention_catalog::{
    PreparedRetentionCatalogMutation, PreparedRetentionCatalogSwitch, RetentionCatalog,
};

#[derive(Debug)]
// Keep the original prepaid owners inline. Boxing the existing mutation would
// add a heap allocation and require another admission at this shared boundary.
#[allow(clippy::large_enum_variant)]
enum Prepared {
    Mutation(PreparedRetentionCatalogMutation),
    Switch(PreparedRetentionCatalogSwitch),
}

#[derive(Debug)]
pub(super) struct CatalogAdmission {
    commit_seq: u64,
    prepared: Prepared,
}

pub(super) fn prepare(
    catalog: &RetentionCatalog,
    operation: &IntegrationOperation,
    commit_seq: u64,
) -> Result<Option<CatalogAdmission>> {
    let prepared = match operation {
        IntegrationOperation::RegisterRetentionGeneration { generation } => {
            retention_catalog::validate_build_prefix(generation, commit_seq)?;
            catalog.prepare_register(generation).map(Prepared::Mutation)
        }
        IntegrationOperation::PublishRetentionGeneration { generation } => {
            retention_catalog::validate_ready_prefix(generation, commit_seq)?;
            catalog.prepare_ready(generation).map(Prepared::Mutation)
        }
        IntegrationOperation::FailRetentionGeneration {
            generation,
            failure_code,
        } => catalog
            .prepare_failed(Generation(*generation), failure_code)
            .map(Prepared::Mutation),
        IntegrationOperation::ActivateRetentionGeneration { activation } => {
            retention_catalog::validate_activation_commit(activation, commit_seq)?;
            catalog.prepare_activate(activation).map(Prepared::Switch)
        }
        IntegrationOperation::RollbackRetentionGeneration { activation } => {
            retention_catalog::validate_activation_commit(activation, commit_seq)?;
            catalog.prepare_rollback(activation).map(Prepared::Switch)
        }
        _ => return Ok(None),
    }
    .map_err(retention_catalog::catalog_error)?;
    Ok(Some(CatalogAdmission {
        commit_seq,
        prepared,
    }))
}

impl CatalogAdmission {
    pub(super) fn validate_current(
        &self,
        catalog: &RetentionCatalog,
        operation: &IntegrationOperation,
        commit_seq: u64,
    ) -> Result<()> {
        self.validate(operation, commit_seq)?;
        match &self.prepared {
            Prepared::Mutation(prepared) => catalog.validate_prepared(prepared),
            Prepared::Switch(prepared) => catalog.validate_prepared_switch(prepared),
        }
        .map_err(retention_catalog::catalog_error)
    }

    pub(super) fn validate(&self, operation: &IntegrationOperation, commit_seq: u64) -> Result<()> {
        let matches = match (&self.prepared, operation) {
            (
                Prepared::Mutation(prepared),
                IntegrationOperation::RegisterRetentionGeneration { generation },
            ) => prepared.matches_register(generation),
            (
                Prepared::Mutation(prepared),
                IntegrationOperation::PublishRetentionGeneration { generation },
            ) => prepared.matches_ready(generation),
            (
                Prepared::Mutation(prepared),
                IntegrationOperation::FailRetentionGeneration {
                    generation,
                    failure_code,
                },
            ) => prepared.matches_failed(Generation(*generation), failure_code),
            (
                Prepared::Switch(prepared),
                IntegrationOperation::ActivateRetentionGeneration { activation },
            ) => prepared.matches_activate(activation),
            (
                Prepared::Switch(prepared),
                IntegrationOperation::RollbackRetentionGeneration { activation },
            ) => prepared.matches_rollback(activation),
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
            IntegrationOperation::ActivateRetentionGeneration { activation }
            | IntegrationOperation::RollbackRetentionGeneration { activation } => {
                activation.current
            }
            _ => return Err(corrupt_message("unexpected retention admission operation")),
        };
        match self.prepared {
            Prepared::Mutation(prepared) => catalog.apply_prepared(prepared),
            Prepared::Switch(prepared) => catalog.apply_prepared_switch(prepared).map(|_| ()),
        }
        .map_err(retention_catalog::catalog_error)?;
        Ok(retention_catalog::identity(generation))
    }
}
