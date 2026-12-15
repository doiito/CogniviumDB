//! Policy authority for Claim-derived edges with no separate durable label.
//! The edge inherits only the authenticated source Claim metadata; both real
//! endpoint labels and the relationship-specific policy still have to pass.
use super::*;
use cognivium_policy::{RelationshipDirection, RelationshipView};
use cognivium_query::RelationshipKind;

pub(crate) const MAXIMUM_DERIVED_RELATIONSHIP_BATCH: usize =
    cognivium_authenticated_map::MAXIMUM_BATCH_KEYS / 2;
const MAXIMUM_DERIVED_EDGE_ID_BYTES: usize = 72;

#[derive(Clone, Copy)]
pub(crate) struct DerivedRelationshipCandidate<'a> {
    pub kind: RelationshipKind,
    pub source: &'a ObjectLabelTarget,
    pub source_from: u64,
    pub target: &'a ObjectLabelTarget,
    pub target_from: u64,
}

impl SecurityQueryContext {
    pub(crate) fn decide_derived_relationships(
        &mut self,
        db: &Database,
        candidates: &[DerivedRelationshipCandidate<'_>],
    ) -> Result<Vec<bool>> {
        if candidates.len() > MAXIMUM_DERIVED_RELATIONSHIP_BATCH {
            return Err(Error::InvalidInput(
                "derived relationship candidate batch exceeds its bound".into(),
            ));
        }
        for candidate in candidates {
            validate_candidate(candidate)?;
        }
        let planning_bytes = candidates
            .len()
            .checked_mul(
                std::mem::size_of::<(usize, ObjectLabelTarget)>()
                    + MAXIMUM_DERIVED_EDGE_ID_BYTES
                    + 2 * std::mem::size_of::<&ObjectLabelTarget>()
                    + std::mem::size_of::<bool>()
                    + 4 * std::mem::size_of::<usize>(),
            )
            .ok_or_else(|| {
                Error::InvalidInput("derived relationship candidate batch overflows".into())
            })?;
        let _planning = self.memory.reserve(planning_bytes).map_err(budget_error)?;
        let witness = self.witness.clone();
        scoped(&witness.io, || {
            witness.verify(db)?;
            self.work
                .consume_candidates(candidates.len())
                .map_err(budget_error)?;
            let tenant = &witness.principal.tenant;
            let mut decisions = Vec::new();
            decisions
                .try_reserve_exact(candidates.len())
                .map_err(|_| Error::Backpressure {
                    code: "OBJECT_LABEL_MEMORY".into(),
                    message: "derived relationship decision batch allocation failed".into(),
                })?;
            decisions.resize(candidates.len(), false);
            let mut eligible = Vec::new();
            eligible
                .try_reserve_exact(candidates.len())
                .map_err(|_| Error::Backpressure {
                    code: "OBJECT_LABEL_MEMORY".into(),
                    message: "derived relationship edge batch allocation failed".into(),
                })?;
            for (index, candidate) in candidates.iter().enumerate() {
                let edge = ObjectLabelTarget {
                    kind: ObjectKind::Relationship,
                    id: derived_edge_id(
                        tenant,
                        candidate.kind,
                        &candidate.source.id,
                        candidate.source_from,
                        candidate.target,
                        candidate.target_from,
                    ),
                };
                if !witness
                    .principal
                    .grant
                    .targets
                    .as_ref()
                    .is_some_and(|allowed| {
                        [candidate.source, candidate.target, &edge]
                            .iter()
                            .any(|target| allowed.binary_search(*target).is_err())
                    })
                {
                    eligible.push((index, edge));
                }
            }
            if !eligible.is_empty() {
                let key_count = eligible.len().checked_mul(2).ok_or_else(|| {
                    Error::InvalidInput("derived relationship label batch overflows".into())
                })?;
                let mut targets = Vec::new();
                targets
                    .try_reserve_exact(key_count)
                    .map_err(|_| Error::Backpressure {
                        code: "OBJECT_LABEL_MEMORY".into(),
                        message: "derived relationship label batch allocation failed".into(),
                    })?;
                for (candidate_index, _) in &eligible {
                    let candidate = &candidates[*candidate_index];
                    targets.extend([candidate.source, candidate.target]);
                }
                let labels = self.work.with(|work| {
                    object_labels::query_labels_batch(
                        db,
                        tenant,
                        &targets,
                        witness.authorization_head,
                        witness.security,
                        &self.memory,
                        work,
                    )
                })?;
                let grant = &witness.principal.grant;
                let request = RequestContext {
                    tenant,
                    subject: &witness.principal.subject,
                    agent: grant.agent.as_deref(),
                    purpose: grant.purpose.as_deref(),
                    workspace: grant.workspace.as_deref(),
                    action: "resource.read",
                    capabilities: &grant.capabilities,
                    policy_generation: witness.policy.generation(),
                };
                for (batch_index, (candidate_index, edge)) in eligible.iter().enumerate() {
                    let candidate = &candidates[*candidate_index];
                    let Some(source_labels) =
                        labels.decode(batch_index * 2, tenant, candidate.source)?
                    else {
                        continue;
                    };
                    let Some(target_labels) =
                        labels.decode(batch_index * 2 + 1, tenant, candidate.target)?
                    else {
                        continue;
                    };
                    let source_meta = &source_labels.value.metadata;
                    let target_meta = &target_labels.value.metadata;
                    if !relationship::trusted_metadata_allowed(grant, source_meta)
                        || !relationship::trusted_metadata_allowed(grant, target_meta)
                    {
                        continue;
                    }
                    let source_view = resource_view(tenant, candidate.source, source_meta);
                    let target_view = resource_view(tenant, candidate.target, target_meta);
                    let relationship_view = RelationshipView {
                        object: resource_view(tenant, edge, source_meta),
                        relationship_type: relationship_name(candidate.kind),
                        direction: RelationshipDirection::Outgoing,
                        traversal_from: (candidate.source.kind, &candidate.source.id),
                        source: (candidate.source.kind, &candidate.source.id),
                        target: (candidate.target.kind, &candidate.target.id),
                    };
                    decisions[*candidate_index] = match witness.policy.authorize_relationship_data(
                        &request,
                        &relationship_view,
                        &source_view,
                        &target_view,
                        Some(&[]),
                        &mut self.evaluation,
                    ) {
                        Ok(()) => true,
                        Err(Error::Forbidden) => false,
                        Err(error) => return Err(error),
                    };
                }
            }
            #[cfg(test)]
            object::decision_hook(db);
            witness.verify(db)?;
            Ok(decisions)
        })
    }
}

fn validate_candidate(candidate: &DerivedRelationshipCandidate<'_>) -> Result<()> {
    if candidate.source.kind != ObjectKind::Claim
        || candidate.source.id.len() > 256
        || candidate.target.id.len() > 256
        || !matches!(
            (candidate.kind, candidate.target.kind),
            (RelationshipKind::Subject | RelationshipKind::Object, _)
                | (RelationshipKind::EvidencedBy, ObjectKind::Evidence)
                | (RelationshipKind::Related, ObjectKind::Claim)
        )
    {
        return Err(Error::InvalidInput(
            "derived relationship candidate shape is invalid".into(),
        ));
    }
    Ok(())
}

fn resource_view<'a>(
    tenant: &'a str,
    target: &'a ObjectLabelTarget,
    metadata: &'a ObjectLabelMetadata,
) -> ResourceView<'a> {
    ResourceView {
        tenant,
        id: &target.id,
        kind: target.kind,
        workspace: metadata.workspace.as_deref(),
        owner: metadata.owner.as_deref(),
        classification: metadata.classification.as_deref(),
        source: metadata.source.as_deref(),
        labels: &metadata.labels,
    }
}

fn relationship_name(kind: RelationshipKind) -> &'static str {
    match kind {
        RelationshipKind::Subject => "subject",
        RelationshipKind::Object => "object",
        RelationshipKind::EvidencedBy => "evidenced_by",
        RelationshipKind::Related => "related",
    }
}

fn object_kind_name(kind: ObjectKind) -> &'static str {
    match kind {
        ObjectKind::SecurityPolicy => "security_policy",
        ObjectKind::Claim => "claim",
        ObjectKind::Evidence => "evidence",
        ObjectKind::Observation => "observation",
        ObjectKind::Resource => "resource",
        ObjectKind::Entity => "entity",
        ObjectKind::Artifact => "artifact",
        ObjectKind::Chunk => "chunk",
        ObjectKind::Memory => "memory",
        ObjectKind::Relationship => "relationship",
        ObjectKind::Provenance => "provenance",
        ObjectKind::ExecutionReceipt => "execution_receipt",
    }
}

fn derived_edge_id(
    tenant: &str,
    kind: RelationshipKind,
    source_id: &str,
    source_from: u64,
    target: &ObjectLabelTarget,
    target_from: u64,
) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium.derived-relationship.v1");
    for component in [
        tenant,
        relationship_name(kind),
        "outgoing",
        source_id,
        object_kind_name(target.kind),
        &target.id,
    ] {
        hash.update(&(component.len() as u64).to_le_bytes());
        hash.update(component.as_bytes());
    }
    hash.update(&source_from.to_le_bytes());
    hash.update(&target_from.to_le_bytes());
    format!("derived:{}", hash.finalize().to_hex())
}
