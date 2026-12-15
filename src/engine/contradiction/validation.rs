use super::*;

pub(super) const MAX_EVIDENCE_LINKS: usize = 64;
const MAX_IDENTIFIER_BYTES: usize = 4_096;
const MAX_ACTOR_BYTES: usize = 1_024;
const MAX_REASON_CODE_BYTES: usize = 128;
const MAX_REASON_BYTES: usize = 4_096;

pub(super) fn canonical_open_request(
    request: &OpenContradictionRequest,
) -> Result<([ContradictionClaimRef; 2], Vec<ContradictionEvidenceLink>)> {
    validate_text(&request.actor, MAX_ACTOR_BYTES, "actor")?;
    validate_text(&request.reason_code, MAX_REASON_CODE_BYTES, "reason_code")?;
    validate_text(&request.reason, MAX_REASON_BYTES, "reason")?;
    if request.expected_relation_system_from == Some(0) {
        return Err(Error::InvalidInput(
            "expected relation system_from must be positive".into(),
        ));
    }
    let mut claims = request.claims.clone();
    claims.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    validate_claim_refs(&claims, false)?;
    let mut links = request.evidence_links.clone();
    links.sort();
    validate_links(&links, &claims, false)?;
    Ok((claims, links))
}

pub(super) fn canonical_resolution_request(
    request: &ResolveContradictionRequest,
) -> Result<[ContradictionClaimRef; 2]> {
    if request.expected_relation_system_from == 0 {
        return Err(Error::InvalidInput(
            "expected relation system_from must be positive".into(),
        ));
    }
    validate_resolution(&request.resolution, None, false)?;
    let mut claims = request.claims.clone();
    claims.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    validate_claim_refs(&claims, false)?;
    Ok(claims)
}

pub(super) fn validate_open_borrowed(request: &OpenContradictionRequest) -> Result<()> {
    validate_text(&request.actor, MAX_ACTOR_BYTES, "actor")?;
    validate_text(&request.reason_code, MAX_REASON_CODE_BYTES, "reason_code")?;
    validate_text(&request.reason, MAX_REASON_BYTES, "reason")?;
    if request.expected_relation_system_from == Some(0) {
        return Err(Error::InvalidInput(
            "expected relation system_from must be positive".into(),
        ));
    }
    let claims = ordered_claim_refs(&request.claims);
    validate_claim_ref_view(claims, false)?;
    if request.evidence_links.is_empty() || request.evidence_links.len() > MAX_EVIDENCE_LINKS {
        return Err(Error::InvalidInput(
            "contradiction Evidence links are invalid".into(),
        ));
    }
    let mut links = [&request.evidence_links[0]; MAX_EVIDENCE_LINKS];
    let links = &mut links[..request.evidence_links.len()];
    for (slot, link) in links.iter_mut().zip(&request.evidence_links) {
        *slot = link;
    }
    links.sort_unstable();
    validate_link_view(
        links.len(),
        links.iter().copied(),
        &claims[0].claim_id,
        &claims[1].claim_id,
    )
    .map_err(|_| Error::InvalidInput("contradiction Evidence links are invalid".into()))
}

pub(super) fn validate_resolution_borrowed(request: &ResolveContradictionRequest) -> Result<()> {
    if request.expected_relation_system_from == 0 {
        return Err(Error::InvalidInput(
            "expected relation system_from must be positive".into(),
        ));
    }
    validate_resolution(&request.resolution, None, false)?;
    validate_claim_ref_view(ordered_claim_refs(&request.claims), false)
}

fn ordered_claim_refs(claims: &[ContradictionClaimRef; 2]) -> [&ContradictionClaimRef; 2] {
    if claims[0].claim_id <= claims[1].claim_id {
        [&claims[0], &claims[1]]
    } else {
        [&claims[1], &claims[0]]
    }
}

pub(in crate::engine) fn validate_relation(
    relation: &ContradictionRelation,
    durable: bool,
) -> Result<()> {
    let valid = !relation.tenant_id.trim().is_empty()
        && relation.tenant_id.len() <= MAX_IDENTIFIER_BYTES
        && !relation.left_claim_id.trim().is_empty()
        && relation.left_claim_id.len() <= MAX_IDENTIFIER_BYTES
        && relation.left_claim_id < relation.right_claim_id
        && relation.right_claim_id.len() <= MAX_IDENTIFIER_BYTES
        && relation.id
            == format::relation_id(
                &relation.tenant_id,
                &relation.left_claim_id,
                &relation.right_claim_id,
            )
        && relation.created_commit_seq > 0
        && relation.opened_commit_seq >= relation.created_commit_seq
        && relation.system_from >= relation.opened_commit_seq
        && relation.system_to.is_none()
        && text_valid(&relation.reason_code, MAX_REASON_CODE_BYTES)
        && text_valid(&relation.reason, MAX_REASON_BYTES)
        && validate_links_shape(&relation.evidence_links, relation).is_ok()
        && match relation.status {
            ContradictionStatus::Open => {
                relation.resolution.is_none() && relation.resolved_commit_seq.is_none()
            }
            ContradictionStatus::Resolved => {
                relation.resolved_commit_seq == Some(relation.system_from)
                    && relation.resolution.as_ref().is_some_and(|resolution| {
                        validate_resolution(resolution, Some(relation), true).is_ok()
                    })
            }
        };
    if valid {
        Ok(())
    } else if durable {
        Err(corrupt_message(
            "contradiction relation shape or lifecycle is invalid",
        ))
    } else {
        Err(Error::InvalidInput(
            "contradiction relation shape or lifecycle is invalid".into(),
        ))
    }
}

pub(super) fn validate_claim_refs(
    claims: &[ContradictionClaimRef; 2],
    durable: bool,
) -> Result<()> {
    validate_claim_ref_view([&claims[0], &claims[1]], durable)
}

fn validate_claim_ref_view(claims: [&ContradictionClaimRef; 2], durable: bool) -> Result<()> {
    let valid = claims[0].claim_id < claims[1].claim_id
        && claims.iter().all(|claim| {
            !claim.claim_id.trim().is_empty()
                && claim.claim_id.len() <= MAX_IDENTIFIER_BYTES
                && claim.expected_system_from > 0
        });
    shape_result(valid, durable, "contradiction Claim references are invalid")
}

pub(in crate::engine) fn validate_claim_transitions(
    transitions: &[ContradictionClaimTransition],
    relation: &ContradictionRelation,
) -> Result<()> {
    let valid = transitions.len() <= 2
        && transitions
            .windows(2)
            .all(|pair| pair[0].claim_id < pair[1].claim_id)
        && transitions.iter().all(|transition| {
            transition.expected_system_from > 0
                && matches!(
                    transition.claim_id.as_str(),
                    id if id == relation.left_claim_id || id == relation.right_claim_id
                )
        });
    shape_result(
        valid,
        true,
        "contradiction Claim transitions are not canonical",
    )
}

pub(in crate::engine) fn ensure_claim_transition_is_unblocked(
    state: &State,
    claim_id: &str,
    new_status: ClaimStatus,
) -> Result<()> {
    if new_status != ClaimStatus::Contested
        && state
            .knowledge
            .open_contradictions_by_claim
            .get(claim_id)
            .is_some_and(|relations| !relations.is_empty())
    {
        return Err(Error::Conflict(
            "Claim participates in an open contradiction; resolve the relation first".into(),
        ));
    }
    Ok(())
}

pub(super) fn intervals_overlap(left: &Claim, right: &Claim) -> bool {
    left.valid_from < right.valid_to.unwrap_or(i64::MAX)
        && right.valid_from < left.valid_to.unwrap_or(i64::MAX)
}

fn validate_links_shape(
    links: &[ContradictionEvidenceLink],
    relation: &ContradictionRelation,
) -> Result<()> {
    validate_link_view(
        links.len(),
        links.iter(),
        &relation.left_claim_id,
        &relation.right_claim_id,
    )
}

fn validate_link_view<'a>(
    count: usize,
    links: impl Iterator<Item = &'a ContradictionEvidenceLink>,
    left: &str,
    right: &str,
) -> Result<()> {
    let mut previous: Option<&ContradictionEvidenceLink> = None;
    let mut left_supported = false;
    let mut right_supported = false;
    let mut refuted = false;
    if count == 0 || count > MAX_EVIDENCE_LINKS {
        return Err(corrupt_message(
            "contradiction Evidence links are not canonical",
        ));
    }
    for link in links {
        if previous.is_some_and(|old| old >= link)
            || link.evidence_id.trim().is_empty()
            || link.evidence_id.len() > MAX_IDENTIFIER_BYTES
            || (link.claim_id != left && link.claim_id != right)
        {
            return Err(corrupt_message(
                "contradiction Evidence links are not canonical",
            ));
        }
        previous = Some(link);
        left_supported |=
            link.claim_id == left && link.polarity == ContradictionEvidencePolarity::Support;
        right_supported |=
            link.claim_id == right && link.polarity == ContradictionEvidencePolarity::Support;
        refuted |= link.polarity == ContradictionEvidencePolarity::Refute;
    }
    if !left_supported || !right_supported {
        return Err(corrupt_message(
            "each contradiction endpoint requires supporting Evidence",
        ));
    }
    if !refuted {
        return Err(corrupt_message(
            "a contradiction requires explicit refuting Evidence",
        ));
    }
    Ok(())
}

fn validate_links(
    links: &[ContradictionEvidenceLink],
    claims: &[ContradictionClaimRef; 2],
    durable: bool,
) -> Result<()> {
    validate_link_view(
        links.len(),
        links.iter(),
        &claims[0].claim_id,
        &claims[1].claim_id,
    )
    .map_err(|error| {
        if durable {
            error
        } else {
            Error::InvalidInput("contradiction Evidence links are invalid".into())
        }
    })
}

fn validate_resolution(
    resolution: &ContradictionResolution,
    relation: Option<&ContradictionRelation>,
    durable: bool,
) -> Result<()> {
    let policy_shape = match resolution.resolver.kind {
        ContradictionResolverKind::Reviewer => resolution.resolver.version.is_none(),
        ContradictionResolverKind::Policy => resolution
            .resolver
            .version
            .as_ref()
            .is_some_and(|version| text_valid(version, MAX_REASON_CODE_BYTES)),
    };
    let dominant_shape = match resolution.kind {
        ContradictionResolutionKind::DominantClaim => {
            resolution.dominant_claim_id.as_ref().is_some_and(|id| {
                relation.is_none_or(|relation| {
                    id == &relation.left_claim_id || id == &relation.right_claim_id
                })
            })
        }
        ContradictionResolutionKind::ContextDependent
        | ContradictionResolutionKind::FalsePositive => resolution.dominant_claim_id.is_none(),
    };
    shape_result(
        policy_shape
            && dominant_shape
            && text_valid(&resolution.resolver.id, MAX_ACTOR_BYTES)
            && text_valid(&resolution.reason_code, MAX_REASON_CODE_BYTES)
            && text_valid(&resolution.reason, MAX_REASON_BYTES),
        durable,
        "contradiction resolution is invalid",
    )
}

fn validate_text(value: &str, maximum: usize, name: &str) -> Result<()> {
    if text_valid(value, maximum) {
        Ok(())
    } else {
        Err(Error::InvalidInput(format!(
            "{name} is required and exceeds its allowed bound"
        )))
    }
}

fn text_valid(value: &str, maximum: usize) -> bool {
    !value.trim().is_empty() && value.len() <= maximum
}

fn shape_result(valid: bool, durable: bool, message: &str) -> Result<()> {
    if valid {
        Ok(())
    } else if durable {
        Err(corrupt_message(message))
    } else {
        Err(Error::InvalidInput(message.into()))
    }
}

#[cfg(test)]
mod borrowed_validation_tests;
