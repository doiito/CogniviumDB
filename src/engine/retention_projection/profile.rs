use std::sync::Arc;

use cognivium_common::{Deadline, Result as CommonResult, StableError};
use cognivium_retention_paged::build::{
    RetentionExternalGenerationSources, RetentionExternalRecordSource,
    profile_external_retention_source,
};
use cognivium_retention_paged::format::RetentionTable;

use super::source::AuthorityRetentionRecordSource;
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};

#[derive(Debug, Clone)]
pub(in crate::engine) struct ProfiledAuthorityRetentionSources {
    pub(in crate::engine) source_head: u64,
    pub(in crate::engine) source_digest: [u8; 32],
    pub(in crate::engine) tables: RetentionExternalGenerationSources,
}

pub(in crate::engine) fn profile_authority_retention_sources(
    repository: &dyn AuthorityRepository,
    durable_head: u64,
    deadline: Deadline,
) -> CommonResult<ProfiledAuthorityRetentionSources> {
    if durable_head == 0 {
        return Err(contract(
            "retention generation requires a non-zero durable authority head",
        ));
    }
    let captured = repository
        .capture_authority(durable_head, durable_head)
        .map_err(authority_error)?;
    let source = captured.projection_source().map_err(authority_error)?;
    if source.head() != durable_head {
        return Err(contract(
            "retention authority coverage does not match the durable head",
        ));
    }
    let authority: Arc<dyn AuthorityReadSnapshot> = captured.into();
    let table_source = |table| {
        Arc::new(AuthorityRetentionRecordSource::new(
            Arc::clone(&authority),
            table,
            durable_head,
        )) as Arc<dyn RetentionExternalRecordSource>
    };
    let schedule = profile_external_retention_source(
        RetentionTable::Schedule,
        durable_head,
        table_source(RetentionTable::Schedule),
        deadline,
    )?;
    let chunk = profile_external_retention_source(
        RetentionTable::Chunk,
        durable_head,
        table_source(RetentionTable::Chunk),
        deadline,
    )?;
    let evidence = profile_external_retention_source(
        RetentionTable::Evidence,
        durable_head,
        table_source(RetentionTable::Evidence),
        deadline,
    )?;
    let claim = profile_external_retention_source(
        RetentionTable::Claim,
        durable_head,
        table_source(RetentionTable::Claim),
        deadline,
    )?;
    Ok(ProfiledAuthorityRetentionSources {
        source_head: source.head(),
        source_digest: source.digest(),
        tables: RetentionExternalGenerationSources {
            schedule,
            chunk,
            evidence,
            claim,
        },
    })
}

fn authority_error(error: crate::Error) -> StableError {
    super::source::authority_error(error)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_AUTHORITY_CONTRACT", message)
}
