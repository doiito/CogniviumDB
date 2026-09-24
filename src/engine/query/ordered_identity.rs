use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{OrderedIdentity, OrderedIdentityDomain, OrderedIdentityIndex};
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
    match OrderedIdentityIndex::rebuild_fallible(
        memory.clone(),
        CommitSeq(state.commit_seq),
        claims.chain(resources),
    ) {
        Ok(index) => Ok(RebuildOutcome {
            directory: std::sync::Arc::new(index),
            degraded: false,
        }),
        Err(error) if error.retryable => Ok(RebuildOutcome {
            directory: std::sync::Arc::new(OrderedIdentityIndex::empty(memory)),
            degraded: true,
        }),
        Err(error) => Err(index_error(error)),
    }
}

pub(in crate::engine) fn synchronize(
    index: &dyn cognivium_index_ordered::OrderedIdentityDirectory,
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
    index
        .apply_commit_fallible(CommitSeq(commit), &mut identities)
        .map(|_| ())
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
