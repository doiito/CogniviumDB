use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{OrderedIdentity, OrderedIdentityDomain, OrderedIdentityIndex};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::engine::State;
use crate::{Error, Result};

pub(in crate::engine) fn rebuild(
    state: &State,
    memory: SharedMemoryBudget,
) -> Result<std::sync::Arc<dyn cognivium_index_ordered::OrderedIdentityDirectory>> {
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
    OrderedIdentityIndex::rebuild_fallible(
        memory,
        CommitSeq(state.commit_seq),
        claims.chain(resources),
    )
    .map(|index| std::sync::Arc::new(index) as _)
    .map_err(index_error)
}

pub(in crate::engine) fn synchronize(
    index: &dyn cognivium_index_ordered::OrderedIdentityDirectory,
    state: &State,
    commit: u64,
) -> Result<()> {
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
        .map_err(index_error)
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

fn index_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::Conflict(format!("{}: {}", error.code, error.message))
    }
}
