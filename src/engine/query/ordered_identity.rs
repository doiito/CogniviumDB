use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{
    OrderedIdentity, OrderedIdentityDirectory, OrderedIdentityDomain, OrderedIdentityProvider,
    OrderedIdentityProviderKey,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::engine::State;
use crate::{Error, Result};

pub(in crate::engine) struct RebuildOutcome {
    pub directory: std::sync::Arc<dyn cognivium_index_ordered::OrderedIdentityDirectory>,
    pub degraded: bool,
}

pub(in crate::engine) fn rebuild(
    state: &State,
    memory: SharedMemoryBudget,
    provider: &dyn OrderedIdentityProvider,
) -> Result<RebuildOutcome> {
    let claims = state
        .knowledge
        .claims
        .values()
        .map(|claim| identity(OrderedIdentityDomain::Claim, &claim.tenant_id, &claim.id));
    let resources = state.resource.resources.values().map(|resource| {
        identity(
            OrderedIdentityDomain::Resource,
            &resource.tenant_id,
            &resource.id,
        )
    });
    let key = provider.key();
    let mut identities = claims.chain(resources);
    match provider.rebuild_fallible(memory.clone(), CommitSeq(state.commit_seq), &mut identities) {
        Ok(directory) => {
            validate_directory(directory.as_ref(), &key, CommitSeq(state.commit_seq))?;
            Ok(RebuildOutcome {
                directory,
                degraded: false,
            })
        }
        Err(error) if error.retryable => {
            let directory = provider.empty(memory).map_err(index_error)?;
            validate_directory(directory.as_ref(), &key, CommitSeq(0))?;
            Ok(RebuildOutcome {
                directory,
                degraded: true,
            })
        }
        Err(error) => Err(index_error(error)),
    }
}

fn validate_directory(
    directory: &dyn OrderedIdentityDirectory,
    expected_provider: &OrderedIdentityProviderKey,
    expected_watermark: CommitSeq,
) -> Result<()> {
    let snapshot = directory.snapshot().map_err(index_error)?;
    validate_snapshot(&snapshot, expected_provider, expected_watermark).map_err(index_error)
}

pub(in crate::engine) fn synchronize(
    index: &dyn cognivium_index_ordered::OrderedIdentityDirectory,
    expected_provider: &OrderedIdentityProviderKey,
    state: &State,
    commit: u64,
) -> cognivium_common::Result<()> {
    let claims = state
        .knowledge
        .claims
        .values()
        .filter(move |claim| claim.system_from == commit)
        .map(|claim| identity(OrderedIdentityDomain::Claim, &claim.tenant_id, &claim.id));
    let resources = state
        .resource
        .resources
        .values()
        .filter(move |resource| resource.system_from == commit)
        .map(|resource| {
            identity(
                OrderedIdentityDomain::Resource,
                &resource.tenant_id,
                &resource.id,
            )
        });
    let mut identities = claims.chain(resources);
    let snapshot = index.apply_commit_fallible(CommitSeq(commit), &mut identities)?;
    validate_snapshot(&snapshot, expected_provider, CommitSeq(commit))
}

fn validate_snapshot(
    snapshot: &cognivium_index_ordered::OrderedIdentityIndexSnapshot,
    expected_provider: &OrderedIdentityProviderKey,
    expected_watermark: CommitSeq,
) -> cognivium_common::Result<()> {
    if &snapshot.provider != expected_provider || snapshot.watermark != expected_watermark {
        return Err(cognivium_common::StableError::new(
            "ORDERED_IDENTITY_PROVIDER_CONTRACT",
            "provider identity or published watermark differs from the requested operation",
        ));
    }
    Ok(())
}

fn identity(
    domain: OrderedIdentityDomain,
    tenant: &str,
    id: &str,
) -> cognivium_common::Result<OrderedIdentity> {
    Ok(OrderedIdentity {
        domain,
        tenant: TenantId::parse(tenant)?,
        id: ResourceId::parse(id)?,
    })
}

pub(in crate::engine) fn index_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::Conflict(format!("{}: {}", error.code, error.message))
    }
}
