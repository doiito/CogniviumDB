use cognivium_common::SharedMemoryBudget;
use cognivium_index_ordered::{
    OrderedIdentity, OrderedIdentityDirectory, OrderedIdentityDomain, OrderedIdentityProvider,
    OrderedIdentityProviderKey, OrderedRelationshipTarget,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::engine::State;
use crate::model::{ResourceObject, ResourcePayload};
use crate::{Error, Result};

pub(in crate::engine) struct RebuildOutcome {
    pub directory: std::sync::Arc<dyn cognivium_index_ordered::OrderedIdentityDirectory>,
    pub degraded: bool,
    pub relationship_degraded: bool,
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
    let (directory, degraded) = match provider.rebuild_fallible(
        memory.clone(),
        CommitSeq(state.commit_seq),
        &mut identities,
    ) {
        Ok(directory) => {
            validate_directory(directory.as_ref(), &key, CommitSeq(state.commit_seq))?;
            (directory, false)
        }
        Err(error) if error.retryable => {
            let directory = provider.empty(memory).map_err(index_error)?;
            validate_directory(directory.as_ref(), &key, CommitSeq(0))?;
            (directory, true)
        }
        Err(error) => return Err(index_error(error)),
    };
    let relationship_degraded = if degraded {
        true
    } else {
        let mut targets = state
            .resource
            .resource_versions
            .iter()
            .flat_map(relationship_targets_for_resource);
        match directory
            .rebuild_relationship_targets_fallible(CommitSeq(state.commit_seq), &mut targets)
        {
            Ok(snapshot) => {
                validate_relationship_snapshot(&snapshot, &key, CommitSeq(state.commit_seq))
                    .map_err(index_error)?;
                false
            }
            Err(error)
                if error.retryable
                    || error.code.as_str() == "ORDERED_RELATIONSHIP_TARGET_UNSUPPORTED" =>
            {
                true
            }
            Err(error) => return Err(index_error(error)),
        }
    };
    Ok(RebuildOutcome {
        directory,
        degraded,
        relationship_degraded,
    })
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

pub(in crate::engine) fn synchronize_relationship_targets(
    index: &dyn cognivium_index_ordered::OrderedIdentityDirectory,
    expected_provider: &OrderedIdentityProviderKey,
    state: &State,
    commit: u64,
) -> cognivium_common::Result<()> {
    let mut targets = state
        .resource
        .resource_versions
        .iter()
        .filter(move |resource| resource.system_from == commit)
        .flat_map(relationship_targets_for_resource);
    let snapshot = match index.apply_relationship_targets_fallible(CommitSeq(commit), &mut targets)
    {
        Ok(snapshot) => snapshot,
        Err(error) if error.code.as_str() == "ORDERED_RELATIONSHIP_TARGET_UNSUPPORTED" => {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    validate_relationship_snapshot(&snapshot, expected_provider, CommitSeq(commit))
}

pub(in crate::engine) fn relationship_snapshot(
    index: &dyn cognivium_index_ordered::OrderedIdentityDirectory,
    expected_provider: &OrderedIdentityProviderKey,
) -> Result<Option<cognivium_index_ordered::OrderedRelationshipTargetIndexSnapshot>> {
    match index.relationship_snapshot() {
        Ok(snapshot) => {
            if &snapshot.provider != expected_provider {
                return Err(index_error(cognivium_common::StableError::new(
                    "ORDERED_IDENTITY_PROVIDER_CONTRACT",
                    "relationship target provider identity differs from the selected provider",
                )));
            }
            Ok(Some(snapshot))
        }
        Err(error) if error.code.as_str() == "ORDERED_RELATIONSHIP_TARGET_UNSUPPORTED" => Ok(None),
        Err(error) => Err(index_error(error)),
    }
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

fn validate_relationship_snapshot(
    snapshot: &cognivium_index_ordered::OrderedRelationshipTargetIndexSnapshot,
    expected_provider: &OrderedIdentityProviderKey,
    expected_watermark: CommitSeq,
) -> cognivium_common::Result<()> {
    if &snapshot.provider != expected_provider || snapshot.watermark != expected_watermark {
        return Err(cognivium_common::StableError::new(
            "ORDERED_IDENTITY_PROVIDER_CONTRACT",
            "relationship target provider identity or watermark differs from the requested operation",
        ));
    }
    Ok(())
}

fn relationship_targets_for_resource(
    resource: &ResourceObject,
) -> impl Iterator<Item = cognivium_common::Result<OrderedRelationshipTarget>> + '_ {
    let primary = Some(relationship_target(resource, &resource.id));
    let canonical = match &resource.payload {
        ResourcePayload::Entity { canonical_id, .. } if canonical_id != &resource.id => {
            Some(relationship_target(resource, canonical_id))
        }
        _ => None,
    };
    [primary, canonical].into_iter().flatten()
}

fn relationship_target(
    resource: &ResourceObject,
    link: &str,
) -> cognivium_common::Result<OrderedRelationshipTarget> {
    Ok(OrderedRelationshipTarget {
        tenant: TenantId::parse(&resource.tenant_id)?,
        link: link.to_owned(),
        id: ResourceId::parse(&resource.id)?,
    })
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
